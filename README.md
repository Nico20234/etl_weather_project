# ETL Climático – Mercedes, Buenos Aires

## Descripción del proyecto
Este proyecto implementa un **pipeline ETL** utilizando **Apache Airflow** y **Python**, que simula datos climáticos de Mercedes, Buenos Aires (temperatura, humedad y velocidad del viento) y los carga en una base de datos **MySQL**.  

El flujo ETL consta de tres fases:
1. **Extracción (Extract):** Se generan datos simulados para representar mediciones climáticas.
2. **Transformación (Transform):** Se procesan los datos (redondeo, filtrado y preparación para la carga).
3. **Carga (Load):** Los datos transformados se insertan en la tabla `weather_mercedes` dentro de la base `climadb`.

El proyecto es totalmente reproducible y permite ejecutar el pipeline diariamente o de forma manual.

---

## Tecnologías utilizadas
- **Python 3.12**
- **Apache Airflow 2.9.2**
- **MySQL** (XAMPP o cualquier servidor MySQL)
- **Pandas** (para manejo de datos tabulares)
- **Airflow PythonOperator** para ejecutar tareas ETL

---

## Estructura del proyecto


