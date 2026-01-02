from airflow import DAG  # Importa la clase DAG de Airflow
from airflow.operators.python import PythonOperator  # Operador para ejecutar funciones Python
from datetime import datetime, timedelta  # Manejo de fechas y tiempos
import os  # Operaciones de sistema de archivos
import pandas as pd  # Manejo de datos en DataFrames
import logging  # Logging para mensajes de depuración
import chromedriver_autoinstaller  # Instala automáticamente el chromedriver adecuado

# Selenium imports
from selenium import webdriver  # Controlador web para automatizar Chrome
from selenium.webdriver.chrome.options import Options  # Opciones para Chrome
from selenium.webdriver.chrome.service import Service  # Servicio para ChromeDriver
from selenium.webdriver.common.by import By  # Selección de elementos por tipo
from selenium.webdriver.support.ui import WebDriverWait  # Espera explícita
from selenium.webdriver.support import expected_conditions as EC  # Condiciones de espera

NOMBRE_GRUPO = "Grupo 17"  # Nombre del grupo para identificar la entrega
OUTPUT_PATH = "/tmp/flashscore_data"  # Carpeta donde se guardará el CSV dentro del contenedor
RESULT_CSV = os.path.join(OUTPUT_PATH, "resultados_partidos.csv")  # Ruta completa del archivo CSV

default_args = {
    'owner': 'grupo 17',  # Propietario del DAG
    'start_date': datetime.today() - timedelta(days=1),  # Fecha de inicio del DAG
    'retries': 1,  # Número de reintentos en caso de fallo
    'retry_delay': timedelta(minutes=5),  # Tiempo de espera entre reintentos
    'email_on_failure': False,  # No enviar email en caso de fallo
    'depends_on_past': False  # No depende de ejecuciones anteriores
}

def scrape_flashscore(**kwargs):
    """
    Función principal que realiza el scraping de resultados y estadísticas de partidos de Flashscore.
    Guarda los datos en un archivo CSV.
    """
    # Configuración de Selenium con headless Chrome
    # Instala el chromedriver compatible y obtiene la ruta
    driver_path = chromedriver_autoinstaller.install(path="/tmp")
    print(f"Driver instalado en: {driver_path}")  # baja/instala la versión compatible
    
    # Configura las opciones de Chrome para modo headless y otras optimizaciones
    options = webdriver.ChromeOptions()
    options.add_argument("--headless=new")  # Ejecuta Chrome sin interfaz gráfica
    options.add_argument("--no-sandbox")  # Desactiva el sandbox (requerido en algunos entornos)
    options.add_argument("--disable-dev-shm-usage")  # Evita problemas de memoria compartida

    # Inicializa el servicio de ChromeDriver
    service = Service(driver_path)

    # URL de resultados de partidos de Flashscore Argentina
    url = "https://www.flashscore.com.ar/futbol/argentina/primera-nacional/resultados/"
    driver = webdriver.Chrome(service=service, options=options)  # Inicia el navegador
    driver.get(url)  # Abre la página
    print(driver.title)  # Muestra el título de la página

    # Espera a que cargue la tabla de partidos usando una clase específica
    WebDriverWait(driver, 20).until(
        EC.presence_of_all_elements_located((By.CSS_SELECTOR, "div.wcl-participant_bctDY"))
    )

    partidos = []  # Lista para guardar datos de cada partido

    # Cada partido tiene dos divs con clases para local y visitante, y los spans para resultados
    # Buscamos los contenedores principales de partidos
    contenedores_partidos = driver.find_elements(By.CSS_SELECTOR, "div.event__match")
    url_estadisticas = []  # Lista para guardar URLs de estadísticas de cada partido
    index = 0
    for partido in contenedores_partidos:
        try:
            # Extrae nombres de equipos y resultados
            local = partido.find_element(By.CSS_SELECTOR, "div.event__homeParticipant").text.strip()
            visitante = partido.find_element(By.CSS_SELECTOR, "div.event__awayParticipant").text.strip()
            resultado_local = partido.find_element(By.CSS_SELECTOR, "span.event__score--home").text.strip()
            resultado_visitante = partido.find_element(By.CSS_SELECTOR, "span.event__score--away").text.strip()

            # Construye la URL de estadísticas para cada partido
            elemento_a = partido.find_element(By.CSS_SELECTOR, "a.eventRowLink")
            url_estadisticas.insert(index, elemento_a.get_attribute("href").split("?")[0] + "estadisticas/0/?" + elemento_a.get_attribute("href").split("?")[1])
            index += 1

            # Agrega los datos del partido a la lista
            partidos.append({
                "equipo_local": local,
                "equipo_visitante": visitante,
                "resultado_local": resultado_local,
                "resultado_visitante": resultado_visitante})
        except Exception as e:
            logging.warning(f"No se pudo extraer un partido: {e}")    

    estadisticasXpartido = []  # Lista para guardar estadísticas de cada partido

    # Recorre cada URL de estadísticas y extrae los datos relevantes
    for url_estadistica in url_estadisticas:
        driver.get(url_estadistica)
        WebDriverWait(driver, 20).until(
            EC.presence_of_all_elements_located((By.CSS_SELECTOR, "strong.wcl-simpleText_2t3pL"))
        )
        estadisticas = driver.find_elements(By.CSS_SELECTOR, "strong.wcl-simpleText_2t3pL")
        # Inicializa variables para cada estadística
        posesion_local = ""
        posesion_visitante = ""
        corners_local = ""
        corners_visitante = ""
        rojas_local = ""
        rojas_visitante = ""
        amarillas_local = ""
        amarillas_visitante = ""
        remates_total_local = ""
        remates_total_visitante = ""
        remates_puerta_local = ""
        remates_puerta_visitante = ""
        # Extrae las estadísticas específicas según el índice
        for i in range(len(estadisticas)):
            if i == 0:
                posesion_local = estadisticas[i].text.strip()
            elif i == 2:
                posesion_visitante = estadisticas[i].text.strip()
            elif i == 3:
                remates_total_local = estadisticas[i].text.strip()
            elif i == 5:
                remates_total_visitante = estadisticas[i].text.strip()
            elif i == 6:
                remates_puerta_local = estadisticas[i].text.strip()
            elif i == 8:
                remates_puerta_visitante = estadisticas[i].text.strip()
            elif i == 9:
                corners_local = estadisticas[i].text.strip()
            elif i == 11:
                corners_visitante = estadisticas[i].text.strip()
            elif i > 12:
                break
            '''
            elif i == 12:
                amarillas_local = estadisticas[i].text.strip()
            elif i == 14:
                amarillas_visitante = estadisticas[i].text.strip()
            elif i == 15:
                rojas_local = estadisticas[i].text.strip()
            elif i == 17:
                rojas_visitante = estadisticas[i].text.strip()
            '''
        estadisticasXpartido.append({
            "posesion_local": posesion_local,
            "posesion_visitante": posesion_visitante,   
            "remates_total_local": remates_total_local,
            "remates_total_visitante": remates_total_visitante,
            "remates_puerta_local": remates_puerta_local,
            "remates_puerta_visitante": remates_puerta_visitante,
            "corners_local": corners_local,
            "corners_visitante": corners_visitante
        })
        '''
        "rojas_local": rojas_local,
        "rojas_visitante": rojas_visitante,
        "amarillas_local": amarillas_local,
        "amarillas_visitante": amarillas_visitante
        
        })
        '''
    driver.quit()

    for partido in partidos:
        partido["posesion_local"] = estadisticasXpartido[partidos.index(partido)]["posesion_local"]
        partido["posesion_visitante"] = estadisticasXpartido[partidos.index(partido)]["posesion_visitante"]
        partido["remates_total_local"] = estadisticasXpartido[partidos.index(partido)]["remates_total_local"]
        partido["remates_total_visitante"] = estadisticasXpartido[partidos.index(partido)]["remates_total_visitante"]
        partido["remates_puerta_local"] = estadisticasXpartido[partidos.index(partido)]["remates_puerta_local"]
        partido["remates_puerta_visitante"] = estadisticasXpartido[partidos.index(partido)]["remates_puerta_visitante"]
        partido["corners_local"] = estadisticasXpartido[partidos.index(partido)]["corners_local"]
        partido["corners_visitante"] = estadisticasXpartido[partidos.index(partido)]["corners_visitante"]

    # Crea la carpeta de salida si no existe y guarda los datos en un CSV
    os.makedirs(OUTPUT_PATH, exist_ok=True)
    df = pd.DataFrame(partidos)  # Convierte la lista de partidos en DataFrame
    df.to_csv(RESULT_CSV, index=False, encoding="utf-8")  # Guarda el DataFrame como CSV
    logging.info(f"Archivo CSV guardado en {RESULT_CSV}")
    print(f"Archivo CSV guardado en {RESULT_CSV}")

'''
def exportar_logs_reales_zip(**kwargs):
    import zipfile
    import os
    ds = kwargs['ds']
    dag_id = kwargs['dag'].dag_id
    output_dir = "/tmp/output"
    os.makedirs(output_dir, exist_ok=True)
    logs_dir = f"/usr/local/airflow/logs/dag_id={dag_id}"
    zip_file = f"{output_dir}/logs_{ds}.zip"
    with zipfile.ZipFile(zip_file, 'w', zipfile.ZIP_DEFLATED) as zipf:
        if os.path.exists(logs_dir):
            for root, dirs, files in os.walk(logs_dir):
                for file in files:
                    file_path = os.path.join(root, file)
                    arcname = os.path.relpath(file_path, os.path.dirname(logs_dir))
                    zipf.write(file_path, arcname)
            logging.info(f"[INFO] Logs comprimidos en: {zip_file}")
            print(f"[INFO] Logs comprimidos en: {zip_file}")
        else:
            zipf.writestr("no_logs_found.txt", "No se encontraron logs en la ruta especificada")
            logging.info(f"[INFO] No se encontraron logs en {logs_dir}, creado ZIP con mensaje")
            print(f"[INFO] No se encontraron logs en {logs_dir}, creado ZIP vacío")

def enviar_correo_manual(**kwargs):
    import smtplib
    from email.mime.multipart import MIMEMultipart
    from email.mime.text import MIMEText
    from email.mime.base import MIMEBase
    from email import encoders
    import os

    DESTINATARIO = {'tucorreo@ejemplo.com'}  # Cambiar por correo destino
    ds = kwargs['ds']

    csv_file = RESULT_CSV
    zip_file = f"/tmp/output/logs_{ds}.zip"

    smtp_user = os.environ.get('SMTP_USER')
    smtp_password = os.environ.get('SMTP_PASSWORD')
    if not smtp_user or not smtp_password:
        raise ValueError("Las variables SMTP_USER y SMTP_PASSWORD deben estar configuradas")

    msg = MIMEMultipart()
    msg['From'] = smtp_user
    msg['To'] = ",".join(DESTINATARIO)
    msg['Subject'] = f"Entrega {NOMBRE_GRUPO} - {ds}"

    body = f"""
    Estimados,

    Adjunto la entrega del Trabajo Práctico correspondiente al {NOMBRE_GRUPO}.

    Archivos adjuntos:
    - resultados_partidos.csv: Dataset con resultados extraídos
    - logs_{ds}.zip: Logs del DAG de la ejecución

    Fecha de ejecución: {ds}

    Saludos cordiales,
    {NOMBRE_GRUPO}
    """
    msg.attach(MIMEText(body, 'plain'))

    if os.path.exists(csv_file):
        with open(csv_file, "rb") as attachment:
            part = MIMEBase('application', 'octet-stream')
            part.set_payload(attachment.read())
            encoders.encode_base64(part)
            part.add_header('Content-Disposition', f'attachment; filename={os.path.basename(csv_file)}')
            msg.attach(part)

    if os.path.exists(zip_file):
        with open(zip_file, "rb") as attachment:
            part = MIMEBase('application', 'octet-stream')
            part.set_payload(attachment.read())
            encoders.encode_base64(part)
            part.add_header('Content-Disposition', f'attachment; filename={os.path.basename(zip_file)}')
            msg.attach(part)

    server = smtplib.SMTP('smtp.gmail.com', 587)
    server.starttls()
    server.login(smtp_user, smtp_password)
    server.sendmail(smtp_user, DESTINATARIO, msg.as_string())
    server.quit()
    print(f"[INFO] Correo enviado exitosamente a {DESTINATARIO}")
    '''

with DAG(
    dag_id='tp1_flashscore_scraping_grupo17',  # Identificador único del DAG
    description='DAG para scraping de resultados partidos Flashscore con Selenium',  # Descripción del DAG
    default_args=default_args,  # Argumentos por defecto
    schedule=None,  # No tiene programación automática
    catchup=False,  # No ejecuta tareas pasadas
    max_active_tasks=4,  # Máximo de tareas activas simultáneas
    tags=['flashscore', 'scraping', 'grupo17']  # Etiquetas para organización
) as dag:

    # Tarea principal que ejecuta el scraping
    task_scrape = PythonOperator(
        task_id='scrape_flashscore',
        python_callable=scrape_flashscore,
    )

    '''
    task_export_logs = PythonOperator(
        task_id='exportar_logs_reales_zip',
        python_callable=exportar_logs_reales_zip,
    )

    task_send_email = PythonOperator(
        task_id='enviar_correo_manual',
        python_callable=enviar_correo_manual,
    )
    '''

    task_scrape
