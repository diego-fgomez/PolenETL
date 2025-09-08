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
import time
import json

from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.decorators import dag, task
from airflow.sdk import Variable

logger = logging.getLogger("busqueda_faltantes")

@dag(
    dag_id='busqueda_faltantes',
    start_date=datetime(2025, 1, 1),
    schedule='0 23 * * 2,6',    # 23.00 todos los domingos y martes
    catchup=False,
    tags=['POLEN', 'process']
)
def busqueda_faltantes():

    @task
    def t1_registros_faltantes():
        # Task 1: Busca los datos faltantes del último mes en la Base de Datos
        logger.info("[Busq Falt - T1] ■ Buscando valores nulos del último mes en la Base de Datos...")
        hook = PostgresHook(postgres_conn_id='postgres_polen')
        sql = """
                SELECT id, fecha, id_captador, id_polinico
                FROM medidas
                WHERE (valor IS NULL OR es_imputado = TRUE)
                    AND fecha >= CURRENT_DATE - INTERVAL '1 month';"""
        datos_faltantes = hook.get_records(sql)
               
        logger.info(f"[Busq Falt - T1][✔] Se han encontrado {len(datos_faltantes)} datos faltantes de las últimas semanas.")

        return datos_faltantes


    @task(
    retries=3,
    retry_delay=timedelta(minutes=10),
    retry_exponential_backoff=True
    )
    def t2_busqueda_falt_API(datos_faltantes):
        # Task 2: Consulta para cada registro si se ha actualizado ese valor en la API
        logger.info("[Busq Falt - T2] ■ Explorando si se han actualizado sus valores en la API...")
        url = Variable.get("url_api")
        dicc_pol = Variable.get("dicc_polinicos")  
        dicc_pol = json.loads(dicc_pol)
        
        RETRIES = 5

        datos = []
        for registro in datos_faltantes:
            id, fecha, id_captador, id_polinico = registro
            polinico = dicc_pol[id_polinico]
            
            filtro_dict = {
                "fecha_lectura": f"{fecha} 00:00:00.0",
                "captador": id_captador,
                "tipo_polinico": polinico
            }
            filtro_str = json.dumps(filtro_dict)[1:-1]
            
            params = {
                "filtro": filtro_str,
                "campos": "granos_de_polen_x_metro_cubico",
                "formato": "objects",
                "$init": "0",
                "$limit": "1"
            }

            
            for intento in range(RETRIES):
                try:
                    response = requests.get(url, params=params)
                    response.raise_for_status()

                    registro_api = response.json()["data"]["records"]
                    valor = registro_api[0]['granos_de_polen_x_metro_cubico']
                    
                    if valor is not None:
                        datos.append((valor, id))
                        logger.info(f"[Busq Falt - T2][✔] ID: {id} → Valor: {valor}.")  
                    
                    break
                
                except requests.exceptions.RequestException as e:
                    if intento < RETRIES - 1:
                            logger.error(f"[Busq Falt - T2][⚠️] Error en la solicitud a la API: {e}. Reintentando...")
                            time.sleep(10 * (intento + 1))
                    else:
                        logger.error(f"[Busq Falt - T2][⚠️] Error en la solicitud a la API después de {RETRIES} intentos: {e}")
                        raise
        
        if datos:
            logger.info(f"[Busq Falt - T2][✔] Se han encontrado {len(datos)} nuevos valores faltantes en la API. Cargándolos en la Base de Datos...") 
        else:
            logger.info(f"[Busq Falt - T2][✖] NO se han encontrado nuevos valores faltantes en la API.") 
        return datos
        

    @task()
    def t3_carga_falt_API(datos):
        # Task 3: Carga de los valores faltantes encontrados en la API
        if not datos:
            logger.info("[Busq Falt - T3][✖] No hay datos faltantes que actualizar, omitiendo Task 3.")
            return
    
        hook = PostgresHook(postgres_conn_id='postgres_polen')
        with hook.get_conn() as conn:
            with conn.cursor() as cursor:
                cursor.executemany("""
                    UPDATE medidas
                    SET valor = %s
                    WHERE id = %s;
                """, datos)
            conn.commit()
        
        logger.info(f"[Busq Falt - T3][✔] Se han agregado {len(datos)} nuevos valores faltantes en la Base de Datos.")  


    t1 = t1_registros_faltantes()
    t2 = t2_busqueda_falt_API(t1)
    t3 = t3_carga_falt_API(t2)

    t1 >> t2 >> t3

busqueda_faltantes()