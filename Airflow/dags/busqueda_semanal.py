"""
**Aviso de Copyright**

© Diego Fernández Gómez, 2025. Todos los derechos reservados.

Este material (incluyendo texto, imágenes, código y otros contenidos) forma parte del Trabajo de Fin de Grado titulado *"Diseño de una plataforma ETL para datos heterogéneos para
soportar múltiples dominios de aplicación"*, realizado en el Grado en Ingeniería y Sistemas de Datos, en la Escuela Técnica Superior de Ingenieros de Sistemas de Telecomunicación (ETSIST)
de la Universidad Politécnica de Madrid.

Queda prohibida su reproducción, distribución, comunicación pública, transformación o cualquier otro uso con fines comerciales sin el consentimiento previo y por escrito del autor.
"""

from datetime import datetime, timedelta
import requests
import logging
import json

from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.decorators import dag, task
from airflow.sdk import Variable

logger = logging.getLogger("busqueda_semanal")

@dag(
    dag_id='busqueda_semanal',
    start_date=datetime(2025, 1, 1),
    schedule=None,
    catchup=False,
    tags=['POLEN', 'process']
)
def busqueda_semanal():

    @task
    def t1_ultima_fecha_noNull_BBDD():
        # Task 1: Busca la última fecha de la Base de Datos con valor no Nulo
        logger.info("[Busq Sem - T1] ■ Buscando última fecha con registros en la Base de Datos...")
        hook = PostgresHook(postgres_conn_id='postgres_polen')
        sql = """SELECT MAX(fecha)
                FROM medidas
                WHERE valor IS NOT NULL;"""
        
        result = hook.get_first(sql)
        ultima_fecha_noNull = result[0]

        logger.info(f"[Busq Sem - T1][✔] Última fecha con valor no nulo registrada en la base de datos: {ultima_fecha_noNull}.")
        
        return ultima_fecha_noNull


    @task(
    retries=3,
    retry_delay=timedelta(minutes=10),
    retry_exponential_backoff=True
    )
    def t2_busqueda_sem_API(ultima_fecha_noNull):
        # Task 2: Consulta si desde esa fecha se han actualizado registros en la API
        logger.info("[Busq Sem - T2] ■ Recopilando datos de la API desde esa fecha...")
        fecha_buscar = ultima_fecha_noNull + timedelta(days=1)
        hoy = datetime.today().date()

        url = Variable.get("url_api")
        datos_sem = []

        # API
        while fecha_buscar.date() <= hoy:
            filtro_dict = {
                "fecha_lectura": f"{fecha_buscar} 00:00:00.0"
            }
            filtro_str = json.dumps(filtro_dict)[1:-1]

            params = {
                "filtro": filtro_str,
                "campos": "granos_de_polen_x_metro_cubico,fecha_lectura,captador,tipo_polinico",
                "$limit": 1000,
                "$total": True,
                "distintos": True,
                "formato": "objects",
                "$order": "captador asc,tipo_polinico asc"
            }

            response = requests.get(url, params=params)
            if response.status_code != 200:
                logger.error(f"[Busq Sem - T2][⚠️] Error {response.status_code}: {response.text}\n"
                                "Se forzará un reintento automático en 10 minutos.")
                response.raise_for_status()

            registros = response.json()["data"]["records"]

            datos_sem.extend([item for item in registros if item.get("granos_de_polen_x_metro_cubico") is not None])
            fecha_buscar += timedelta(days=1)

        if datos_sem:
            logger.info(f"[Busq Sem - T2][✔] Se han encontrado {len(datos_sem)} valores de la pasada semana en la API. Transformándolos para su carga en la Base de Datos...")
            return datos_sem
        else:
            logger.info(f"[Busq Sem - T2][✖] NO se han encontrado valores de la semana pasada en la API. Se volverá a probar mañana.")
            Variable.set("actualizacion_semanal", 'no_realizada')
            return None
        

    @task
    def t3_transf_sem_API(datos_sem):
        # Task 3: Transforma los datos de la API conforme a los de la Base de Datos
        if Variable.get("actualizacion_semanal") =='no_realizada':
            logger.info(f"[Busq Sem - T3][✖] Al no encontrarse valores de la semana pasada en la API, se omite el task 3.")
            return None
        dicc_pol = Variable.get("dicc_polinicos", deserialize_json=True)
        dicc_pol_inv = {v: k for k, v in dicc_pol.items()}
        list_capt = Variable.get("list_captadores", deserialize_json=True)

        datos = []
        ids_errores = []
        for reg in datos_sem:
            if reg['granos_de_polen_x_metro_cubico'] is None:
                continue
            fecha = datetime.fromisoformat(reg['fecha_lectura']).date()
            capt_id = reg['captador']
            pol_id = dicc_pol_inv.get(reg['tipo_polinico'])
            if (not pol_id) or (capt_id in list_capt):
                logger.warning(f"[Busq Sem - T3][⚠️] Es posible que haya un nuevo polínico o captador, o se ha alterado el nombre de alguno:"
                                f" FECHA: {reg['fecha_lectura']} - CAPT: {reg['captador']} | POL: {reg['tipo_polinico']}.")
                ids_errores.append(reg.get('_id'))
                continue

            valor = reg.get('granos_de_polen_x_metro_cubico')
            datos.append((valor, fecha, capt_id, pol_id))

        if len(ids_errores) != 0:
            logger.error(f"[Busq Sem - T3][✖] Ha habido errores en los siguientes ids: {ids_errores}.")
        logger.info(f"[Busq Sem - T3][✔] Insertando {len(datos)} registros. Ignorados: {len(ids_errores)}.")
        return datos


    @task
    def t4_carga_sem_API(datos):
        # Task 4: Carga los datos a la Base de Datos
        if Variable.get("actualizacion_semanal") =='no_realizada':
            logger.info(f"[Busq Sem - T4][✖] Al no encontrarse valores de la semana pasada en la API, se omite el task 4.")
            return None
        
        hook = PostgresHook(postgres_conn_id='postgres_polen')
        with hook.get_conn() as conn:
            with conn.cursor() as cursor:
                cursor.executemany("""
                    UPDATE medidas
                    SET valor = %s
                    WHERE fecha = %s AND id_captador = %s AND id_polinico = %s;                                    
                """, datos)
            conn.commit()
        
        Variable.set("actualizacion_semanal", 'realizada')
        logger.info(f"[Busq Sem - T4][✔] Se han agregado {len(datos)} nuevos valores faltantes en la Base de Datos.")  


    t1 = t1_ultima_fecha_noNull_BBDD()
    t2 = t2_busqueda_sem_API(t1)
    t3 = t3_transf_sem_API(t2)
    t4 = t4_carga_sem_API(t3)

    t1 >> t2 >> t3 >> t4

busqueda_semanal()