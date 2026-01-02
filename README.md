# Proyecto de Ciencia de Datos – Extracción de Resultados de Fútbol

## 📌 Descripción del problema
Este proyecto busca abordar el desafío de **predecir los resultados de partidos de fútbol**.  
Para ello, se construyó un **pipeline de datos** que permite obtener y preparar información confiable sobre los encuentros, como primer paso para futuros modelos de predicción.

---

## 📊 Fuente de datos
La información se obtiene de **[Flashscore](https://www.flashscore.com/)**, una plataforma que provee resultados y estadísticas de partidos a nivel mundial.

Los datos recopilados incluyen:

- **Datos generales:**
  - `equipo_local`
  - `equipo_visitante`
  - `resultado_local`
  - `resultado_visitante`

- **Estadísticas de juego:**
  - `posesion_local`
  - `posesion_visitante`
  - `remates_total_local`
  - `remates_total_visitante`
  - `remates_puerta_local`
  - `remates_puerta_visitante`
  - `corners_local`
  - `corners_visitante`

---

## ⚙️ Pipeline de datos

1. **Orquestación con Airflow (Astro CLI):**  
   Se implementó un **DAG** en Airflow para gestionar de manera programada y repetible la extracción y almacenamiento de datos.

2. **Extracción (Scraping con Selenium):**  
   - Navegación automatizada en Flashscore mediante **Selenium**.  
   - Uso de `chromedriver_autoinstaller` para asegurar compatibilidad de versiones con ChromeDriver.

3. **Transformación inicial con pandas:**  
   - Conversión de los datos extraídos en un DataFrame de pandas.
   - Almacenamiento en archivo CSV para su posterior análisis.

---

## 🚀 Tecnologías utilizadas
- [Astro CLI](https://www.astronomer.io/docs/astro/cli/overview)
- [Apache Airflow](https://airflow.apache.org/)
- [Python](https://www.python.org/)
- [Selenium](https://www.selenium.dev/)
- [pandas](https://pandas.pydata.org/)

---