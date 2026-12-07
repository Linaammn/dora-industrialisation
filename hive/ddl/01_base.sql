-- Création de la base Hive du projet.
-- Les tables pointent vers /user/hadoop/datalake (Docker). Sur le cluster,
-- remplacer /user/hadoop par /user/<votre_compte> dans les fichiers 02 à 04.
CREATE DATABASE IF NOT EXISTS dora;
