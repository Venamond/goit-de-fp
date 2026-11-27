#!/bin/bash
# MySQL дозволяє LOAD DATA INFILE лише з /var/lib/mysql-files (secure_file_priv),
# тому копіюємо туди CSV, примонтовані з хоста в /seed
cp /seed/*.csv /var/lib/mysql-files/
