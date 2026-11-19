# === Packages ===
import os
import os.path
import logging

from pipeline.database_management.duckdb_pipeline import DuckDBPipeline
from pipeline.database_management.postgres_loader import PostgreSQLLoader
from pipeline.utils.dbt_tools import dbt_exec

# === Modules ===
from pipeline.utils.input_files import record_input_files_date
from pipeline.utils.output_filenames import OutputFilenameGenerator
from pipeline.utils.sftp_sync import SFTPSync

# === Logger du module ===
logger = logging.getLogger(__name__)

# === Fonctions ===
def anais_staging_pipeline(profile: str, config: dict, db_config: dict):
    """
    Pipeline exécuter pour Staging sur anais.
    Etapes:
        1. Récupération des fichiers d'input csv depuis le SFTP
        2. Connexion à la base Postgres Staging
        3. Création des tables et injection des données
        4. Création des vues via DBT

    Parameters
    ----------
    profile : str
        Profile dbt à utiliser parmis ceux dans 'profiles.yml'.
    config : dict
        Metadata du profile (dans metadata.yml).
    db_config : dict
        Paramètres de configuration de la base DuckDB (dans 'profiles.yml').
    """
    # Initialisation de la config postgres
    sql_folder = config.get("create_table_directory", "output_sql/")
    csv_folder_input = config.get("local_directory_input", "input/")
    csv_folder_output = config.get("local_directory_output", "output/")

    # Récupération des fichiers sur le sftp
    sftp = SFTPSync(download_folder=csv_folder_input)
    sftp.download_all(config["files_to_download"])

    # Remplissage des tables de la base postgres
    pg_loader = PostgreSQLLoader(
        db_config=db_config,
        sql_folder=sql_folder,
        csv_folder_input=csv_folder_input,
        csv_folder_output=csv_folder_output,
    )
    pg_loader.connect()
    pg_loader.run()
    pg_loader.close(commit=True)

    # Création des vues et export
    dbt_exec(
        "run",
        profile,
        "anais",
        config["models_directory"],
        ".",
        install_deps=False,
    )
    dbt_exec("test", profile, "anais", config["models_directory"], ".")


def local_staging_pipeline(profile: str, config: dict, db_config: dict):
    """
    Pipeline exécuter pour Staging en local.
    Etapes:
        1. Connexion à la base DuckDB Staging
        2. Création des tables et injection des données
        3. Création des vues via DBT

    Parameters
    ----------
    profile : str
        Profile dbt à utiliser parmis ceux dans 'profiles.yml'.
    config : dict
        Metadata du profile (dans metadata.yml).
    db_config : dict
        Paramètres de configuration de la base DuckDB (dans 'profiles.yml').
    """
    # Initialisation de la config DuckDB
    sql_folder = config.get("create_table_directory", "output_sql/")
    csv_folder_input = config.get("local_directory_input", "input/")
    csv_folder_output = config.get("local_directory_output", "output/")

    ddb_loader = DuckDBPipeline(
        db_config=db_config,
        sql_folder=sql_folder,
        csv_folder_input=csv_folder_input,
        csv_folder_output=csv_folder_output,
    )

    # Remplissage des tables de la base DuckDB
    ddb_loader.connect()
    # Si la base duckDB Staging existe
    if os.listdir(config["local_directory_input"]) and os.listdir(
        config["create_table_directory"]
    ):
        ddb_loader.run()
        # Date des fichiers source (si récupérés via pipeline.utils.input_files)
        record_input_files_date(ddb_loader.conn, csv_folder_input)

    else:
        logger.error(
            "❌ Aucun moyen de remplir la base DuckDB n'a été trouvé.\n"
            f"- Répertoires vides :\n"
            f"    > .csv : {config['local_directory_input']}\n"
            f"    > .sql : {config['create_table_directory']}"
        )
    duckdb_empty = ddb_loader.is_duckdb_empty()
    ddb_loader.close()

    # Vérifie si la base DuckDB est vide ou non avant de lancer le run dbt
    if not duckdb_empty:
        # Création des vues et export
        dbt_exec(
            "run",
            profile,
            "local",
            config["models_directory"],
            ".",
            install_deps=False,
        )
        dbt_exec("test", profile, "local", config["models_directory"], ".")
    else:
        logger.error(f"❌ Base {db_config['path']} vide ")


def anais_project_pipeline(
    profile: str,
    config: dict,
    db_config: dict,
    staging_db_config: dict,
    today: str
):
    """
    Pipeline exécuter pour un projet (différent de Staging) sur anais.
    Etapes:
        1. Connexion à la base Postgres Staging
        2. Récupération des tables nécessaires de la base Staging -> enregistrement au format csv
        3. Connexion à la base Postgres du projet spécifié
        4. Création des tables et injection des données
        5. Création des vues via DBT
        6. Export des vues au format csv
        7. Envoi des fichiers csv de vues sur le SFTP

    Parameters
    ----------
    profile : str
        Profile dbt à utiliser parmis ceux dans 'profiles.yml'.
    config : dict
        Metadata du profile (dans metadata.yml).
    db_config : dict
        Paramètres de configuration de la base DuckDB (dans 'profiles.yml').
    staging_db_config : dict
        Paramètres de configuration de la base DuckDB Staging (dans 'profiles.yml').
    today : str
        Date du jour (format YYYY_MM_DD), utilisée dans le nommage des fichiers exportés.
    """
    # --- Projet ---
    # Initialisation de la config postgres
    sql_folder = config.get("create_table_directory", "output_sql/")
    csv_folder_input = config.get("local_directory_input", "input/")
    csv_folder_output = config.get("local_directory_output", "output/")

    # Récupération des fichiers sur le sftp
    sftp = SFTPSync(download_folder=csv_folder_input)
    sftp.download_all(config["files_to_download"])

    # Connexion à la base postgres
    pg_loader = PostgreSQLLoader(
        db_config=db_config,
        sql_folder=sql_folder,
        csv_folder_input=csv_folder_input,
        csv_folder_output=csv_folder_output,
    )
    pg_loader.connect()

    # Remplissage des tables de la base postgres
    pg_loader.run()
    pg_loader.close(commit=True)

    # Création des vues et export
    dbt_exec("run", profile, "anais", config["models_directory"], ".")
    dbt_exec("test", profile, "anais", config["models_directory"], ".")

    # Upload les vues
    pg_loader.connect()
    pg_loader.export_csv(config["files_to_upload"], date=today)
    pg_loader.close()

    # Upload les tables qui servent à la création des vues
    sftp = SFTPSync(download_folder=csv_folder_input)
    sftp.upload_file_to_sftp(
        config["files_to_upload"],
        config["local_directory_output"],
        config["remote_directory_output"],
        date=today,
    )


def local_project_pipeline(
    profile: str,
    config: dict,
    db_config: dict,
    staging_db_config: dict,
    today: str
):
    """
    Pipeline exécuter pour un projet (différent de Staging) en local.
    Nécessite la présence des fichiers csv dans le répertoire d'input.
    Etapes:
        1. Connexion à la base DuckDB Staging
        2. Récupération des tables nécessaires de la base Staging -> enregistrement au format csv
        3. Connexion à la base DuckDB du projet spécifié
        4. Création des tables et injection des données
        5. Création des vues via DBT
        6. Export des vues au format csv en local

    Parameters
    ----------
    profile : str
        Profile dbt à utiliser parmis ceux dans 'profiles.yml'.
    config : dict
        Metadata du profile (dans metadata.yml).
    db_config : dict
        Paramètres de configuration de la base DuckDB (dans 'profiles.yml').
    staging_db_config : dict
        Paramètres de configuration de la base DuckDB Staging (dans 'profiles.yml').
    today : str
        Date du jour (format YYYY_MM_DD), utilisée dans le nommage des fichiers exportés.
    """
    # Initialisation de la config DuckDB
    sql_folder = config.get("create_table_directory", "output_sql/")
    csv_folder_input = config.get("local_directory_input", "input/")
    csv_folder_output = config.get("local_directory_output", "output/")
    db_path = db_config.get("path", "data/duckdb_database.duckdb")

    ddb_loader = DuckDBPipeline(
        db_config=db_config,
        sql_folder=sql_folder,
        csv_folder_input=csv_folder_input,
        csv_folder_output=csv_folder_output,
    )

    # Remplissage des tables de la base postgres
    ddb_loader.connect()

    if os.listdir(config["local_directory_input"]) and os.listdir(
        config["create_table_directory"]
    ):
        ddb_loader.run()
    else:
        logger.error(
            "❌ Aucun moyen de remplir la base DuckDB n'a été trouvé.\n"
            f"- Base DuckDB Staging introuvable à : {staging_db_config['path']}\n"
            f"- OU répertoires vides :\n"
            f"    > .csv : {config['local_directory_input']}\n"
            f"    > .sql : {config['create_table_directory']}"
        )
    duckdb_empty = ddb_loader.is_duckdb_empty()
    ddb_loader.close()

    # # Vérifie si la base DuckDB est vide ou non avant de lancer le run dbt
    if not duckdb_empty:
        # Création des vues et export
        dbt_exec("run", profile, "local", config["models_directory"], ".")
        dbt_exec("test", profile, "local", config["models_directory"], ".")

        # Upload les vues
        ddb_loader.connect()
        ddb_loader.export_csv(config["files_to_upload"], date=today)
    else:
        logger.error(f"❌ Base {db_config['path']} vide ")
    ddb_loader.close()


def local_project_pipeline_with_sftp(
    profile: str,
    config: dict,
    db_config: dict,
    staging_db_config: dict,
    today: str,
    use_sftp: bool = False,
    dry_run_upload: bool = False,
):
    """
    Pipeline exécutée pour un projet (différent de Staging) en local, avec export
    nommé selon la date des fichiers d'input et dépôt optionnel sur le SFTP.
    Toute erreur bloquante lève une exception (code retour non nul pour les relances cron).
    Etapes:
        1. Connexion à la base DuckDB du projet
        2. Copie des tables 'table_to_copy' depuis la base DuckDB Staging si elle existe,
           sinon création des tables et injection des données depuis les csv
        3. Création des vues et tests via DBT
        4. Export des vues 'files_to_upload' en csv : '<préfixe>_<YYYYMMDD>.csv' pour les vues
           connues de OutputFilenameGenerator, 'sa_<csv>_<today>.csv' pour les autres
        5. (Optionnel) Dépôt des csv sur le SFTP dans 'remote_directory_output'

    Parameters
    ----------
    profile : str
        Profile dbt à utiliser parmis ceux dans 'profiles.yml'.
    config : dict
        Metadata du profile (dans metadata.yml).
    db_config : dict
        Paramètres de configuration de la base DuckDB (dans 'profiles.yml').
    staging_db_config : dict
        Paramètres de configuration de la base DuckDB Staging (dans 'profiles.yml').
    today : str
        Date du jour (format YYYY_MM_DD), utilisée pour les vues sans date d'input.
    use_sftp : bool, optional
        Dépose les fichiers exportés sur le SFTP, by default False.
    dry_run_upload : bool, optional
        Simule le dépôt SFTP sans envoyer les fichiers, by default False.
    """
    csv_folder_input = config.get("local_directory_input", "input/")
    csv_folder_output = config.get("local_directory_output", "output/")
    staging_db_path = staging_db_config["path"]

    ddb_loader = DuckDBPipeline(
        db_config=db_config,
        sql_folder=config.get("create_table_directory", "output_sql/"),
        csv_folder_input=csv_folder_input,
        csv_folder_output=csv_folder_output,
    )

    # 1-2. Remplissage de la base DuckDB du projet
    ddb_loader.connect()
    try:
        if os.path.isfile(staging_db_path) and config.get("table_to_copy"):
            logger.info(f"Copie des tables depuis la base Staging {staging_db_path}")
            ddb_loader.copy_tables_from_staging(staging_db_path, config["table_to_copy"])
        elif os.listdir(csv_folder_input) and os.listdir(config["create_table_directory"]):
            logger.info("Base Staging introuvable : chargement depuis les fichiers csv")
            ddb_loader.run()
        else:
            raise FileNotFoundError(
                "Aucun moyen de remplir la base DuckDB n'a été trouvé :\n"
                f"- Base DuckDB Staging introuvable à : {staging_db_path}\n"
                f"- OU répertoires vides :\n"
                f"    > .csv : {csv_folder_input}\n"
                f"    > .sql : {config['create_table_directory']}"
            )
        duckdb_empty = ddb_loader.is_duckdb_empty()
    finally:
        ddb_loader.close()

    if duckdb_empty:
        raise RuntimeError(f"Base {db_config['path']} vide après chargement")

    # 3. Création des vues et tests
    dbt_exec("run", profile, "local", config["models_directory"], ".")
    dbt_exec("test", profile, "local", config["models_directory"], ".")

    # 4. Export des vues avec les noms datés selon les fichiers d'input
    dated_filenames = OutputFilenameGenerator(staging_db_path).generate_filenames()
    views_to_export: dict = config["files_to_upload"]
    filenames = {
        view_name: dated_filenames.get(view_name) or f"sa_{csv_name}_{today}.csv"
        for view_name, csv_name in views_to_export.items()
    }

    failed_exports = []
    ddb_loader.connect()
    try:
        for view_name, filename in filenames.items():
            try:
                ddb_loader.export_view_to_csv(
                    view_name, os.path.join(csv_folder_output, filename)
                )
            except Exception as e:
                logger.error(f"❌ Échec de l'export de {view_name} : {e}")
                failed_exports.append(view_name)
    finally:
        ddb_loader.close()

    if failed_exports:
        raise RuntimeError(f"Export csv en échec pour : {failed_exports}")
    logger.info(f"{len(filenames)} fichier(s) exporté(s) dans {csv_folder_output}")

    # 5. Dépôt SFTP (optionnel)
    if not use_sftp:
        logger.info("Dépôt SFTP désactivé : fichiers disponibles uniquement en local.")
        return

    logger.info("Dépôt SFTP simulé (dry-run)." if dry_run_upload else "Dépôt des fichiers sur le SFTP.")
    SFTPSync(download_folder=csv_folder_input).upload_file_to_sftp(
        views_to_export,
        csv_folder_output,
        config["remote_directory_output"],
        generated_filenames=filenames,
        dry_run=dry_run_upload,
        strict=True,
    )
