"""
**Aviso de Copyright**

© Diego Fernández Gómez, 2025. Todos los derechos reservados.

Este material (incluyendo texto, imágenes, código y otros contenidos) forma parte del Trabajo de Fin de Grado titulado *"Diseño de una plataforma ETL para datos heterogéneos para
soportar múltiples dominios de aplicación"*, realizado en el Grado en Ingeniería y Sistemas de Datos, en la Escuela Técnica Superior de Ingenieros de Sistemas de Telecomunicación (ETSIST)
de la Universidad Politécnica de Madrid.

Queda prohibida su reproducción, distribución, comunicación pública, transformación o cualquier otro uso con fines comerciales sin el consentimiento previo y por escrito del autor.
"""

from dateutil.relativedelta import relativedelta
from datetime import datetime, timedelta, date
from psycopg2.extras import execute_batch
import pandas as pd
import requests
import logging
import json
import time

from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.decorators import dag, task
from airflow.sdk import Variable

logger = logging.getLogger("inicializar_bbdd")


tablas_BBDD = """
        CREATE TABLE IF NOT EXISTS captadores (
            codigo VARCHAR (10) PRIMARY KEY,
            nombre VARCHAR (100),
            descripcion TEXT,
            url TEXT,
            ubicacion VARCHAR (200),
            localidad VARCHAR (100),
            codigo_postal INT,
            nombre_zbs VARCHAR (100),
            geocodigo_zbs INT,
            fecha_inauguracion DATE,
            altura INT,
            altitud INT,
            x_utm FLOAT,
            y_utm FLOAT,
            lat FLOAT,
            lon FLOAT,
            red_esp_aerobiologia BOOLEAN,
            url_calendario TEXT,
            edificio VARCHAR (200),
            departamento_responsable VARCHAR (200),
            contacto_email VARCHAR (100),
            titularidad VARCHAR (50)
        );

        CREATE TABLE IF NOT EXISTS estaciones (
            clave VARCHAR (10) PRIMARY KEY,
            nombre VARCHAR (100),
            fecha_inicio DATE,
            fecha_fin DATE
        );

        CREATE TABLE IF NOT EXISTS polinicos (
            etiqueta VARCHAR (10) PRIMARY KEY,
            nombre VARCHAR (100),
            nombres_comunes TEXT,
            tipo_polinico VARCHAR (100),
            taxones VARCHAR(100),
            polinizacion VARCHAR(10),
            FOREIGN KEY (polinizacion) REFERENCES estaciones(clave)
        );


        CREATE TABLE IF NOT EXISTS medidas (
            id SERIAL PRIMARY KEY,
            fecha DATE,
            id_estacion VARCHAR,
            id_captador VARCHAR,
            id_polinico VARCHAR,
            valor FLOAT,
            es_imputado BOOLEAN DEFAULT FALSE,
            FOREIGN KEY (id_captador) REFERENCES captadores(codigo),
            FOREIGN KEY (id_polinico) REFERENCES polinicos(etiqueta),
            FOREIGN KEY (id_estacion) REFERENCES estaciones(clave)
        );
        
        CREATE INDEX IF NOT EXISTS idx_fecha_captador_polinico
            ON medidas (fecha, id_captador, id_polinico);
        
        """

año_actual = datetime.now().year
estaciones = {
        "INV": ("Invierno",  date(año_actual - 1, 12, 21), date(año_actual, 3, 20)),
        "PRI": ("Primavera", date(año_actual, 3, 21), date(año_actual, 6, 20)),
        "VER": ("Verano",    date(año_actual, 6, 21), date(año_actual, 9, 22)),
        "OTO": ("Otoño",     date(año_actual, 9, 23), date(año_actual, 12, 20)),
    }


@dag(
    dag_id='inicializar_bbdd',
    start_date=datetime(2025, 1, 1),
    schedule='@once',
    catchup=False,
    tags=['POLEN', 'init']
)
def inicializar_bbdd():

    @task
    def t1_crear_bbdd():
        # Task 1: Crear la Base de Datos 'polen'
        logger.info("[Creacion BBDD - T1] ■ Creando la base de datos 'polen'...")

        hook = PostgresHook(postgres_conn_id='postgres_admin')
        conn = hook.get_conn()
        conn.autocommit = True

        with conn.cursor() as cursor:
            cursor.execute("SELECT 1 FROM pg_catalog.pg_database WHERE datname = 'polen';")
            if cursor.fetchone() is None:
                logger.info("[Creacion BBDD - T1][✖] La base de datos 'polen' no existe. Creando base de datos...")
                cursor.execute("CREATE DATABASE polen;")
                logger.info("[Creacion BBDD - T1][✔] Base de datos 'polen' creada correctamente.")
            else:
                logger.info("[Creacion BBDD - T1][✔] La base de datos 'polen' ya existe.")
        conn.autocommit = False
        logger.info("[Creacion BBDD - T1][✔] Base de datos creada correctamente.")


    @task
    def t2_crear_tablas():
        # Task 2: Crear tablas en la Base de Datos
        logger.info("[Creacion BBDD - T2] ■ Creando tablas en la base de datos...")

        hook = PostgresHook(postgres_conn_id='postgres_polen')
        with hook.get_conn() as conn:
            with conn.cursor() as cursor:
                cursor.execute(tablas_BBDD)
                conn.commit()
        logger.info("[Creacion BBDD - T2][✔] Tablas creadas correctamente.")



    @task
    def t3_cargar_estaciones():
        # Task 3: Cargar estaciones
        logger.info("[Creacion BBDD - T3] ■ Cargando estaciones...")

        list_estaciones = [
            (clave, nombre, fecha_inicio.isoformat(), fecha_fin.isoformat())
            for clave, (nombre, fecha_inicio, fecha_fin) in estaciones.items()
        ]
        
        hook = PostgresHook(postgres_conn_id='postgres_polen')
        with hook.get_conn() as conn:
            with conn.cursor() as cursor:
                cursor.executemany("""
                    INSERT INTO estaciones (clave, nombre, fecha_inicio, fecha_fin)
                    VALUES (%s, %s, %s, %s)
                """, list_estaciones)
            conn.commit()
            logger.info("[Creacion BBDD - T3][✔] Estaciones cargadas correctamente.")
    
    @task
    def t4_cargar_captadores():
        # Task 4: Cargar captadores desde CSV
        logger.info("[Creacion BBDD - T4] ■ Cargando captadores...")

        list_cap = ['ALCA', 'ALCO', 'ALER', 'ARAN', 'AYTM', 'COSL', 'FACF', 'GETA', 'LEGA', 'ROZA', 'VILL']
        Variable.set("list_captadores", list_cap, serialize_json=True)

        path_captadores = Variable.get("path_csv_captadores", "/opt/airflow/dags/data/initial_data/captadores.csv")
        df = pd.read_csv(path_captadores, sep=';')

        df['fecha_inauguracion'] = pd.to_datetime(df['fecha_inauguracion'], errors='coerce').dt.date
        df['red_esp_aerobiologia'] = df['red_esp_aerobiologia'].astype(bool)

        df = df.where(pd.notnull(df), None)
        list_df = df.to_records(index=False).tolist()

        hook = PostgresHook(postgres_conn_id='postgres_polen')
        with hook.get_conn() as conn:
            with conn.cursor() as cursor:
                cursor.executemany("""
                    INSERT INTO captadores (codigo, nombre, descripcion, url, ubicacion, localidad, codigo_postal, nombre_zbs, geocodigo_zbs, fecha_inauguracion, altura, altitud,
                                            x_utm, y_utm, lat, lon, red_esp_aerobiologia, url_calendario, edificio, departamento_responsable, contacto_email, titularidad)

                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                """, list_df)
            conn.commit()
        logger.info("[Creacion BBDD - T4][✔] Captadores cargados correctamente.")


    @task
    def t5_cargar_polinicos():
        # Task 5: Cargar polinicos desde CSV
        logger.info("[Creacion BBDD - T5] ■ Cargando polínicos...")

        dicc_pol = {
            "GRA": "Gramíneas",
            "ABE": "Abedul",
            "ALI": "Aligustre",
            "ALS": "Aliso",
            "ART": "Artemisia",
            "CAS": "Castaño",
            "COM": "Compuestas",
            "COR": "Corylus",
            "CUP": "Cupresáceas/Taxáceas",
            "ERI": "Ericaceae",
            "FRE": "Fresno",
            "MOR": "Moreras",
            "OLI": "Olivo",
            "OLM": "Olmos",
            "PNI": "PNI (Polen no identificado)",
            "PIN": "Pinos",
            "PLA": "Plantago",
            "PLP": "Plátano de paseo",
            "POP": "Populus",
            "QUE": "Quenopodiáceas/Amarantáceas",
            "QRC": "Quercus",
            "RUM": "Rumex (Acederas)",
            "SAU": "Sauces",
            "URT": "Urticaceae (Ortigas)",
            "EUC": "Eucalipto",
            "ARC": "Arce",
            "OTR": "Otros"
        }
        dicc_pol_str = json.dumps(dicc_pol, ensure_ascii=False)
        Variable.set("dicc_polinicos", dicc_pol_str)

        path_polinicos = Variable.get("path_csv_polinicos", "/opt/airflow/dags/data/initial_data/polinicos.csv")
        df = pd.read_csv(path_polinicos, sep=';')

        df = df.where(pd.notnull(df), None)
        list_df = df.to_records(index=False).tolist()

        hook = PostgresHook(postgres_conn_id='postgres_polen')
        with hook.get_conn() as conn:
            with conn.cursor() as cursor:
                cursor.executemany("""
                    INSERT INTO polinicos (etiqueta, nombre, nombres_comunes, tipo_polinico, taxones, polinizacion)
                    VALUES (%s, %s, %s, %s, %s, %s)
                """, list_df)
            conn.commit()
        logger.info("[Creacion BBDD - T5][✔] Polínicos cargados correctamente.")


    @task
    def t6_cargar_medidas():
        # Task 6: Cargar medidas desde CSV
        logger.info("[Creacion BBDD - T6] ■ Cargando medidas históricas...")

        path_medidas = Variable.get("path_csv_medidas", "/opt/airflow/dags/data/initial_data/medidas_historicas.csv")
        df = pd.read_csv(path_medidas, sep=';')
        
        df['fecha'] = pd.to_datetime(df['fecha'], errors='coerce').dt.date
        df['es_imputado'] = df['es_imputado'].astype(bool)

        list_df = [     # SQL no convierte a null los nan o NA de pandas
            tuple(None if pd.isna(x) else x for x in row)
            for row in df.to_records(index=False).tolist()]
        
        hook = PostgresHook(postgres_conn_id='postgres_polen')
        with hook.get_conn() as conn:
            with conn.cursor() as cursor:
                cursor.executemany("""
                    INSERT INTO medidas (fecha, id_estacion, id_captador, id_polinico, valor, es_imputado)
                    VALUES (%s, %s, %s, %s, %s, %s)
                """, list_df)
            conn.commit()
        logger.info("[Creacion BBDD - T6][✔] Medidas históricas cargadas correctamente.")


    @task
    def t7_creacion_dias_año_actual():
        # Task 7: Genera de los dias del año actual con valores de polen nulos en la Base de Datos
        logger.info("[Creacion BBDD - T7] ■ Generando los días de este año en la Base de Datos...")

        dicc_pol = Variable.get("dicc_polinicos", deserialize_json=True)
        list_capt = Variable.get("list_captadores", deserialize_json=True)

        año_actual = datetime.today().year
        fecha_inicio = date(año_actual, 1, 1)
        fecha_hoy = datetime.today().date()

        datos = []
        fecha = fecha_inicio
        while fecha < fecha_hoy:
            # Determinar estación
            est_id = "INV"      # Si no cae en ningún rango, es el invierno del siguiente año
            for clave_est, (_, fecha_ini, fecha_fin) in estaciones.items():
                if fecha_ini <= fecha <= fecha_fin:
                    est_id = clave_est
                    break

            for capt_id in list_capt:
                for pol_id in dicc_pol.keys():
                    datos.append((fecha, est_id, capt_id, pol_id, None))

            fecha += timedelta(days=1)

        # Base de Datos
        hook = PostgresHook(postgres_conn_id='postgres_polen')
        with hook.get_conn() as conn:
            with conn.cursor() as cursor:
                cursor.executemany("""
                    INSERT INTO medidas (fecha, id_estacion, id_captador, id_polinico, valor)
                    VALUES (%s, %s, %s, %s, %s)
                """, datos)
            conn.commit()
        logger.info(f"[Creacion BBDD - T7][✔] Generados {len(datos)} registros nulos de {año_actual} correctamente.")


    @task(
    retries=3,
    retry_delay=timedelta(minutes=5),
    retry_exponential_backoff=True
    )
    def t8_cargar_api():
        # Task 8: Cargar datos actuales desde la API
        logger.info("[Creacion BBDD - T8] ■ Recopilando datos de este año de la API...")

        Variable.set("url_api", 'https://apiscm.comunidad.madrid/t/ciudadanos.comunidad.madrid/sector-publico/catalogo-unificado/v1/recursos/1f2c4851-b69b-4daa-85ae-89f56cabc67d/datos')
        Variable.set("url_api_activity", 'https://datos.comunidad.madrid/api/3/action/package_activity_list?id=mediciones_polen')

        url = Variable.get("url_api")
        datos_api = []
        offset = 0
        limit = 32000
        RETRIES = 5

        # API
        while True:
            params = {
                "$init": offset,
                "$limit": limit,
                "$total": True,
                "distintos": True,
                "formato": "objects",
                "$order": "_id asc"
            }

            for intento in range(RETRIES):
                try:
                    response = requests.get(url, params=params)
                    response.raise_for_status()

                    registros = response.json()["data"]["records"]
                    datos_api.extend(registros)
                    break

                except requests.exceptions.RequestException as e:
                    if intento < RETRIES - 1:
                            logger.error(f"[Creacion BBDD - T8][⚠️] Error en la solicitud a la API: {e}. Reintentando...")
                            time.sleep(10 * (intento + 1))
                    else:
                        logger.error(f"[Creacion BBDD - T8][⚠️] Error en la solicitud a la API después de {RETRIES} intentos: {e}"
                                    "Se forzará un reintento automático en 5 minutos.")
                        raise         

            if len(registros) < limit:
                break
            offset += limit
            
        logger.info(f"[Creacion BBDD - T8][✔] Recogidos {len(datos_api)} registros desde la API. Cargándolos en la Base de Datos...")

        # Dicc para Mapeo
        dicc_polinicos = json.loads(Variable.get("dicc_polinicos"))
        dicc_polinicos_inv = {v: k for k, v in dicc_polinicos.items()}
        list_capt = json.loads(Variable.get("list_captadores"))

        # Transformación Campos
        datos = []
        ids_errores = []
        año_actual = datetime.today().year
        for reg in datos_api:
            fecha = datetime.fromisoformat(reg['fecha_lectura']).date()
            if fecha.year != año_actual:
                continue

            capt_id = reg['captador']
            pol_id = dicc_polinicos_inv.get(reg['tipo_polinico'])
            if not pol_id or capt_id not in list_capt:
                logger.warning(f"[Creacion BBDD - T8][⚠️] Es posible que haya un nuevo polínico o captador, o se ha alterado el nombre de alguno:"
                                f" ID: {reg.get('_id','')} - CAPT: {reg['captador']} | POL: {reg['tipo_polinico']}.")
                ids_errores.append(reg.get('_id'))
                continue

            valor = reg.get('granos_de_polen_x_metro_cubico')
            datos.append((valor, fecha, capt_id, pol_id))

        if len(ids_errores) != 0:
            logger.error(f"[Creacion BBDD - T8][✖] Ha habido errores en los siguientes ids: {ids_errores}.")
        logger.info(f"[Creacion BBDD - T8][✔] Insertando {len(datos)} registros. Ignorados: {len(ids_errores)}.")

        # Base de Datos
        hook = PostgresHook(postgres_conn_id='postgres_polen')
        with hook.get_conn() as conn:
            with conn.cursor() as cursor:
                execute_batch(cursor,"""
                    UPDATE medidas
                    SET valor = %s
                    WHERE fecha = %s AND id_captador = %s AND id_polinico = %s;                                    
                """, datos, page_size=500)
            conn.commit()
        logger.info(f"[Creacion BBDD - T8][✔] Medidas de {año_actual} cargadas correctamente desde la API.")


    @task
    def t9_actualizar_estaciones():
        # Task 9: Actualizar estaciones y selección estación actual
        logger.info("[Creacion BBDD - T9] ■ Actualizando estaciones...")

        fecha_actual = datetime.now().date()
        estaciones_modificar = []
        estacion_actual = 'INV'

        for clave_est, (_, fecha_ini, fecha_fin) in estaciones.items():
            if fecha_fin < fecha_actual:
                nueva_fecha_ini = fecha_ini + relativedelta(years=1)
                nueva_fecha_fin = fecha_fin + relativedelta(years=1)
                estaciones_modificar.append((nueva_fecha_ini, nueva_fecha_fin, clave_est))
            else:
                estacion_actual = clave_est
                break

        Variable.set("estacion_actual", estacion_actual)
        
        hook = PostgresHook(postgres_conn_id='postgres_polen')
        with hook.get_conn() as conn:
            with conn.cursor() as cursor:
                cursor.executemany("""
                    UPDATE estaciones
                    SET fecha_inicio = %s, fecha_fin = %s
                    WHERE clave = %s
                """, estaciones_modificar)
            conn.commit()

        logger.info(f"[Creacion BBDD - T9][✔] Estaciones actualizadas. Estación actual: {estacion_actual}")



    t1 = t1_crear_bbdd()
    t2 = t2_crear_tablas()
    t3 = t3_cargar_estaciones()
    t4 = t4_cargar_captadores()
    t5 = t5_cargar_polinicos()
    t6 = t6_cargar_medidas()
    t7 = t7_creacion_dias_año_actual()
    t8 = t8_cargar_api()
    t9 = t9_actualizar_estaciones()

    t1 >> t2

    t2 >> t3
    t3 >> t5
    t2 >> t4    

    [t3, t4, t5] >> t6
    t6 >> t7
    t7 >> t8
    t8 >> t9


inicializar_bbdd()