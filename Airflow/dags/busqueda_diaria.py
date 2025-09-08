"""
**Aviso de Copyright**

© Diego Fernández Gómez, 2025. Todos los derechos reservados.

Este material (incluyendo texto, imágenes, código y otros contenidos) forma parte del Trabajo de Fin de Grado titulado *"Diseño de una plataforma ETL para datos heterogéneos para
soportar múltiples dominios de aplicación"*, realizado en el Grado en Ingeniería y Sistemas de Datos, en la Escuela Técnica Superior de Ingenieros de Sistemas de Telecomunicación (ETSIST)
de la Universidad Politécnica de Madrid.

Queda prohibida su reproducción, distribución, comunicación pública, transformación o cualquier otro uso con fines comerciales sin el consentimiento previo y por escrito del autor.
"""

from dateutil.relativedelta import relativedelta
from datetime import datetime, timedelta
import requests
import logging
import json

from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.exceptions import AirflowSkipException
from airflow.decorators import dag, task
from airflow.sdk import Variable

logger = logging.getLogger("busqueda_diaria")

@dag(
    dag_id='busqueda_diaria',
    start_date=datetime(2025, 1, 1),
    schedule=None,
    catchup=False,
    tags=['POLEN', 'process']
)
def busqueda_diaria():
    dicc_pol = Variable.get("dicc_polinicos", deserialize_json=True)
    list_capt = Variable.get("list_captadores", deserialize_json=True)
    
    @task
    def t1_ultima_fecha_NULL_BBDD():
        # Task 1: Busca la última fecha de la Base de Datos
        logger.info("[Busq Dia - T1] ■ Buscando última fecha en la Base de Datos...")
        hook = PostgresHook(postgres_conn_id='postgres_polen')
        sql = """
                SELECT MAX(fecha)
                FROM medidas;"""
        ultima_fecha_NULL = hook.get_first(sql)[0]

        logger.info(f"[Busq Dia - T1][✔] Última fecha registrada en la base de datos: {ultima_fecha_NULL}.")

        return ultima_fecha_NULL
    

    @task(
    retries=3,
    retry_delay=timedelta(minutes=10),
    retry_exponential_backoff=True
    )
    def t2_busqueda_dia_API(ultima_fecha_NULL):
        # Task 2: Consulta los registros que hay subidos en la API
        logger.info("[Busq Dia - T2] ■ Recopilando datos de la API del día posterior...")
        fecha_buscar = ultima_fecha_NULL + timedelta(days=1)

        url = Variable.get("url_api")

        filtro_dict = {
            "fecha_lectura": f"{fecha_buscar} 00:00:00.0"
        }
        filtro_str = json.dumps(filtro_dict)[1:-1]

        params = {
            "filtro": filtro_str,
            "campos": "fecha_lectura,captador,tipo_polinico,granos_de_polen_x_metro_cubico",
            "$limit": 1000,
            "$total": True,
            "distintos": True,
            "formato": "objects",
            "$order": "captador asc,tipo_polinico asc"
        }

        response = requests.get(url, params=params)
        logger.info(response.url)
        if response.status_code != 200:
            logger.error(f"[Busq Dia - T2][⚠️] Error {response.status_code}: {response.text}\n"
                            "Se forzará un reintento automático en 10 minutos.")
            response.raise_for_status()

        registros = response.json()["data"]["records"]
        logger.info(f"[Busq Dia - T2][✔] Se han encontrado {len(registros)} valores en la API.")

        return registros


    @task()
    def t3_comprobar_cap_pol(registros):
        # Task 3: Comprobar que los captadores y tipos de polínicos están registrados
        if not registros:
            raise AirflowSkipException("[Busq Sem - T3][✖] No hay registros que comprobar, omitiendo task 3.")

        logger.info("[Busq Dia - T3] ■ Verificando captadores y polínicos...")
        capt_no_reg = [{reg['captador'] for reg in registros
                        if reg['captador'] not in list_capt}]
        
        pol_no_reg = [{reg['tipo_polinico'] for reg in registros
                        if reg['tipo_polinico'] not in dicc_pol.values()}]
        
        if capt_no_reg or pol_no_reg:
            if capt_no_reg:
                logger.warning(f"[Busq Sem - T3][⚠️] Se ha encontrado un nuevo captador, o se ha alterado el nombre de alguno: {capt_no_reg}")
            if pol_no_reg:
                logger.warning(f"[Busq Sem - T3][⚠️] Se ha encontrado un nuevo polínico, o se ha alterado el nombre de alguno: {pol_no_reg}")
        else:
            logger.info("[Busq Dia - T3][✔] Captadores y polínicos esperados.")


    @task
    def t4_creacion_dia_BBDD(ultima_fecha_NULL):
        # Task 4: Genera el dia siguiente (ayer) con los valores de polen nulos en la Base de Datos
        logger.info("[Busq Dia - T4] ■ Generando el día en la Base de Datos...")

        nueva_fecha = ultima_fecha_NULL + timedelta(days=1)
        datos = []
        estacion_actual = Variable.get("estacion_actual")
                     
        for capt_id in list_capt:
            for pol_id in dicc_pol.keys():
                datos.append((nueva_fecha, estacion_actual, capt_id, pol_id, None))

        hook = PostgresHook(postgres_conn_id='postgres_polen')
        with hook.get_conn() as conn:
            with conn.cursor() as cursor:
                cursor.executemany("""
                    INSERT INTO medidas (fecha, id_estacion, id_captador, id_polinico, valor)
                    VALUES (%s, %s, %s, %s, %s)
                """, datos)
            conn.commit()

        logger.info(f"[Busq Sem - T4][✔] Se han creado los registros para el dia {nueva_fecha} en la Base de Datos.")


    @task
    def t5_comprobar_cambio_estacion():
        # Task 5: Comprobación si ha habido cambio de estación
        logger.info("[Busq Dia - T5] ■ Comprobando si ha habido cambio de estación...")

        fecha_actual = datetime.now().date()
        estacion_actual = Variable.get("estacion_actual")
        
        hook = PostgresHook(postgres_conn_id='postgres_polen')
        with hook.get_conn() as conn:
            with conn.cursor() as cursor:
                cursor.execute("""
                    SELECT clave
                    FROM estaciones
                    WHERE %s BETWEEN fecha_inicio AND fecha_fin
                    LIMIT 1
                """, (fecha_actual))
                id_estacion = cursor.fetchone()
        
        if estacion_actual != id_estacion:
            with hook.get_conn() as conn:
                with conn.cursor() as cursor:
                    cursor.execute("""
                    UPDATE estaciones
                    SET 
                        fecha_inicio = fecha_inicio + INTERVAL '1 year',
                        fecha_fin = fecha_fin + INTERVAL '1 year'
                    WHERE clave = %s
                """, (estacion_actual))
                conn.commit()

            Variable.set("estacion_actual", id_estacion)
            logger.info(f"[Busq Dia - T5][✔] Ha habido un cambio de estación: {estacion_actual} → {id_estacion}")
        else:
            logger.info("no ha habido cambio de estacion")

        logger.info(f"[Busq Dia - T5][✔] Revisión completada para el día {fecha_actual}.")

    t1 = t1_ultima_fecha_NULL_BBDD()
    t2 = t2_busqueda_dia_API(t1)
    t3 = t3_comprobar_cap_pol(t2)
    t4 = t4_creacion_dia_BBDD(t1)
    t5 = t5_comprobar_cambio_estacion()

    t1 >> t2 >> t3 >> t4 >> t5

busqueda_diaria()