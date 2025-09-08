"""
**Aviso de Copyright**

© Diego Fernández Gómez, 2025. Todos los derechos reservados.

Este material (incluyendo texto, imágenes, código y otros contenidos) forma parte del Trabajo de Fin de Grado titulado *"Diseño de una plataforma ETL para datos heterogéneos para
soportar múltiples dominios de aplicación"*, realizado en el Grado en Ingeniería y Sistemas de Datos, en la Escuela Técnica Superior de Ingenieros de Sistemas de Telecomunicación (ETSIST)
de la Universidad Politécnica de Madrid.

Queda prohibida su reproducción, distribución, comunicación pública, transformación o cualquier otro uso con fines comerciales sin el consentimiento previo y por escrito del autor.
"""

from datetime import datetime, timezone, timedelta
import requests
import logging

from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.operators.empty import EmptyOperator
from airflow.decorators import dag, task
from airflow.sdk import Variable

logger = logging.getLogger("controlador")

@dag(
    dag_id='controlador',
    start_date=datetime(2025, 1, 1),
    schedule='10 7 * * *',      # 07.10 todos los dias del año
    catchup=False,
    tags=['POLEN', 'trigger']
)
def controlador():

    @task(
    retries=13,
    retry_delay=timedelta(minutes=5),
    retry_exponential_backoff=True,
    max_retry_delay=timedelta(minutes=120)
)
    def t1_check_actualizacion():
        # Task 1: Identifica la última actualización de la API
        logger.info(f"[Trig Api - T1] ■ Consultando API para indentificar si se ha actualizado recientemente.")
        url = Variable.get("url_api_activity")

        response = requests.get(url)
        if response.status_code != 200:
            logger.error(f"[Trig Api - T1][⚠️] Error {response.status_code}: {response.text}\n"
                            "Se forzará un reintento automático en unos minutos.")
            response.raise_for_status()
        data = response.json()
        
        ult_act = data.get('result', [])
        if not ult_act:
            raise ValueError(f"[Trig Api - T1][✖] No se ha detectado actividades recientes. Se reintentará en unos instantes.")

        fecha_str = ult_act[0]['timestamp']
        fecha_utc = datetime.fromisoformat(fecha_str).replace(tzinfo=timezone.utc)

        zona_local = timezone(timedelta(hours=2))
        fecha_local = fecha_utc.astimezone(zona_local)
        ahora_local = datetime.now(zona_local)

        diff_horas = (ahora_local - fecha_local).total_seconds() / 3600
        logger.info(f"[Trig Api - T1][✔] Hace {diff_horas} desde la última actualización de la API.")
        

        if diff_horas <= 2:
            logger.info(f"[Trig Api - T1][✔] La API ya ha sido actualizada, procediendo a mandar la alerta...")
            logger.info(f"[Trig Api - T2][✔] Se lanzará 'busqueda_diaria'.")
            return True
            
        else:
            logger.info(f"[Trig Api - T1][✖] La API todavia no ha sido actualizada. Se reintentará en unos instantes")
            raise ValueError(f"[Trig Api - T1][✖] La API todavia no ha sido actualizada. Se reintentará en unos instantes")
                    

    trigger_diaria = TriggerDagRunOperator(
        task_id="trigger_diaria",
        trigger_dag_id="busqueda_diaria",
        wait_for_completion=False
    )

    
    @task.branch
    def t2_triggers_decision():
        # Task 2: Identifica si el proceso semanal se debe de lanzar
        logger.info(f"[Trig Api - T2] ■ Revisando si es necesario lanzar 'busqueda_semanal'.")
        act_sem = Variable.get("actualizacion_semanal")

        hoy = datetime.now(timezone(timedelta(hours=2)))
        trigger_semanal = (hoy.weekday() == 1) or (act_sem =='no_realizada')

        if trigger_semanal:
            Variable.set("actualizacion_semanal", 'realizandose')
            logger.info(f"[Trig Api - T1][✔] Se lanzará la alerta también a 'busqueda_semanal.")
            return "trigger_semanal"    #task id
        else:
            logger.info(f"[Trig Api - T1][✖] No es necesario lanzar la alerta 'busqueda_semanal.")
            return "fin"    #task id
  

    trigger_semanal = TriggerDagRunOperator(
        task_id="trigger_semanal",
        trigger_dag_id="busqueda_semanal",
        wait_for_completion=False
    )

    fin = EmptyOperator(task_id="fin")


    t1 = t1_check_actualizacion()
    t2 = t2_triggers_decision()


    t1 >> trigger_diaria >> t2
    t2 >> [trigger_semanal, fin]

controlador()