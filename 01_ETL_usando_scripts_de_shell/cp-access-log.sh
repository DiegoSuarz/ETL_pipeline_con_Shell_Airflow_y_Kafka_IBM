# cp-access-log.sh
# This script downloads the file 'web-server-access-log.txt.gz'
# from "https://cf-courses-data.s3.us.cloud-object-storage.appdomain.cloud/IBM-DB0250EN-SkillsNetwork/labs/Bash%20Scripting/ETL%20using%20shell%20scripting/".

# The script then extracts the .txt file using gunzip.

# The .txt file contains the timestamp, latitude, longitude 
# and visitor id apart from other data.

# Transforms the text delimeter from "#" to "," and saves to a csv file.
# Loads the data from the CSV file into the table 'access_log' in PostgreSQL database.

# Extract phase

echo "Extracting data"

# Extract the columns 1 (timestamp), 2 (latitude), 3 (longitude) and 
# 4 (visitorid)

cut -d"#" -f1-4 web-server-access-log.txt > extracted-data-cp-access.txt


# Transform phase
echo "Transforming data"

# read the extracted data and replace the colons with commas and
# write it to a csv file
tr "#" "," < extracted-data-cp-access.txt > transformed-data-cp-access.csv

# Load phase
echo "Loading data"

# Send the instructions to connect to 'script' and
# copy the file to the table 'acces_log' through command pipeline.

echo "\c script;\COPY acces_log  FROM '/mnt/c/Users/dg_su/OneDrive - Universidad Tecnologica del Peru/Estudios/Cursos/Analisis de Datos/DATA ENGINEER/ETL y canalizaciones de datos con Shell, Airflow y Kafka/code/01_ETL_usando_scripts_de_shell/transformed-data.csv' DELIMITERS ',' CSV HEADER;" | psql --username=postgres --host=localhost
