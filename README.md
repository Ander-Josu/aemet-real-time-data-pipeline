# AEMET Real-Time Data Pipeline

Pipeline de Data Engineering para ingestar, procesar y visualizar datos meteorológicos de AEMET utilizando Kafka, MinIO, MongoDB y Streamlit.

Este proyecto forma parte de mi transición profesional hacia Data Engineering e Inteligencia Artificial. Después de años trabajando en el ámbito sociosanitario, la gestión de equipos y la docencia, mi objetivo es construir soluciones de datos que no sean solo técnicamente correctas, sino también comprensibles, trazables y útiles para la toma de decisiones.

La idea central del proyecto es convertir datos públicos meteorológicos en una arquitectura organizada por capas: Bronze, Silver y Gold.

---

## Objetivo del proyecto

El objetivo es construir una pipeline capaz de:

- Obtener datos meteorológicos desde AEMET OpenData.
- Enviar los registros a Kafka como sistema de mensajería.
- Guardar los datos crudos en MinIO siguiendo una capa Bronze.
- Transformar y limpiar los registros en una capa Silver.
- Agregar los datos por estación meteorológica en una capa Gold.
- Persistir los resultados finales en MongoDB.
- Visualizar la información en un dashboard interactivo con Streamlit.

---

## Arquitectura

```text
AEMET OpenData API
        ↓
Python Producer
        ↓
Kafka
        ↓
Bronze Consumer
        ↓
MinIO - Bronze Layer
        ↓
Silver Processor
        ↓
MinIO - Silver Layer
        ↓
Gold Aggregation
        ↓
MongoDB - Gold Layer
        ↓
Streamlit Dashboard
