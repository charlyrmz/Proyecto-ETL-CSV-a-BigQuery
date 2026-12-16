# Imagen de Airflow con el paquete citibike_etl instalado.
#
# Se construye desde la raiz del repo (ver docker-compose.yaml):
#   docker compose -f airflow/docker-compose.yaml build
#
# Por que la imagen "slim": no trae proveedores ni extras (solo los que
# vienen por defecto), asi que nada en ella exige pandas 3. La imagen
# normal trae el proveedor de Google, instalado con pandas 3.0.5.
FROM apache/airflow:slim-3.3.2

# Solo lo necesario para instalar el paquete; .dockerignore (lista
# blanca en la raiz) impide que entren .env, llaves JSON o data/.
COPY --chown=airflow:root pyproject.toml README.md /tmp/citibike-etl/
COPY --chown=airflow:root src /tmp/citibike-etl/src

# Se usan los constraints oficiales de Airflow 3.3.2 (vienen dentro de
# la imagen) con la linea de pandas CAMBIADA: Airflow fija pandas==3.0.5
# y el proyecto fija pandas<3. El nucleo de Airflow no depende de pandas,
# asi que se fija pandas==2.3.3 (la version con la que se probo) en vez
# de dejar que pip elija la ultima 2.x: asi el build es reproducible.
# grep comprueba que el cambio se hizo (si el archivo cambiara de
# formato, el build falla), y `pip check` hace fallar el build si alguna
# dependencia queda incompatible.
#
# El extra [postgres] trae el driver (psycopg2) para la base de metadatos:
# la imagen slim trae las librerias de sistema, pero no el driver de
# Python. Ese proveedor no exige pandas (solo como extra opcional).
RUN sed 's/^pandas==.*/pandas==2.3.3/' "${HOME}/constraints.txt" > /tmp/constraints-pandas2.txt \
    && grep -qx 'pandas==2.3.3' /tmp/constraints-pandas2.txt \
    && pip install --no-cache-dir \
        "apache-airflow[postgres]==${AIRFLOW_VERSION}" \
        /tmp/citibike-etl \
        --constraint /tmp/constraints-pandas2.txt \
    && pip check \
    && rm -rf /tmp/citibike-etl /tmp/constraints-pandas2.txt
