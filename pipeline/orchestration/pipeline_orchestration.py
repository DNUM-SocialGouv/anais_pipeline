# === Packages ===
import logging
import os
import os.path
from pathlib import Path

from pipeline.database_management.duckdb_pipeline import DuckDBPipeline
from pipeline.database_management.postgres_loader import PostgreSQLLoader
from pipeline.utils.csv_management import get_csv_delimiters
from pipeline.utils.dbt_tools import dbt_exec

# === Modules ===
from pipeline.utils.input_files import (
    decrypt_gpg_files,
    fetch_latest_inputs,
    record_input_files_date,
)
from pipeline.utils.output_filenames import build_output_files
from pipeline.utils.sftp_sync import SFTPSync

# === Logger du module ===
logger = logging.getLogger(__name__)

# === Fonctions ===
def anais_staging_pipeline(profile: str, config: dict, db_config: dict):
    """
    Pipeline exécuter pour Staging sur anais.
    Etapes:
        1. Récupération des fichiers d'input depuis le SFTP et déchiffrement des fichiers .gpg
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

    files_to_download = config["files_to_download"]

    # Récupération des fichiers sur le sftp et déchiffrement des .gpg
    sftp = SFTPSync(download_folder=csv_folder_input)
    sftp.download_all(files_to_download)
    decrypt_gpg_files(csv_folder_input, files_to_download)

    # Remplissage des tables de la base postgres
    pg_loader = PostgreSQLLoader(
        db_config=db_config,
        sql_folder=sql_folder,
        csv_folder_input=csv_folder_input,
        csv_folder_output=csv_folder_output,
        csv_delimiters=get_csv_delimiters(files_to_download),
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
        csv_delimiters=get_csv_delimiters(config.get("files_to_download")),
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
    today: str
):
    """
    Pipeline exécuter pour un projet (différent de Staging) sur anais.
    Le projet est indépendant de Staging : ses fichiers d'input sont récupérés directement sur le SFTP.
    Etapes:
        1. Récupération des fichiers d'input 'files_to_download' depuis le SFTP
        2. Connexion à la base Postgres du projet spécifié
        3. Création des tables et injection des données
        4. Création des vues via DBT
        5. Export des vues au format csv
        6. Envoi des fichiers csv de vues sur le SFTP

    Parameters
    ----------
    profile : str
        Profile dbt à utiliser parmis ceux dans 'profiles.yml'.
    config : dict
        Metadata du profile (dans metadata.yml).
    db_config : dict
        Paramètres de configuration de la base Postgres (dans 'profiles.yml').
    today : str
        Date du jour (format YYYY_MM_DD), utilisée dans le nommage des fichiers exportés.
    """
    # Initialisation de la config postgres
    sql_folder = config.get("create_table_directory", "output_sql/")
    csv_folder_input = config.get("local_directory_input", "input/")
    csv_folder_output = config.get("local_directory_output", "output/")

    output_files = build_output_files(
        config["files_to_upload"], today, config.get("remote_directory_output")
    )
    files_to_download = config["files_to_download"]

    # Récupération des fichiers sur le sftp
    sftp = SFTPSync(download_folder=csv_folder_input)
    sftp.download_all(files_to_download)
    decrypt_gpg_files(csv_folder_input, files_to_download)

    # Connexion à la base postgres
    pg_loader = PostgreSQLLoader(
        db_config=db_config,
        sql_folder=sql_folder,
        csv_folder_input=csv_folder_input,
        csv_folder_output=csv_folder_output,
        csv_delimiters=get_csv_delimiters(files_to_download),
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
    pg_loader.export_csv(output_files)
    pg_loader.close()

    # Upload les tables qui servent à la création des vues
    sftp = SFTPSync(download_folder=csv_folder_input)
    sftp.upload_file_to_sftp(output_files, csv_folder_output)


def local_project_pipeline(
    profile: str,
    config: dict,
    db_config: dict,
    today: str
):
    """
    Pipeline exécuter pour un projet (différent de Staging) en local.
    Nécessite la présence des fichiers csv dans le répertoire d'input
    (pour les télécharger depuis le SFTP, utiliser pipeline.run_local_with_sftp).
    Etapes:
        1. Connexion à la base DuckDB du projet spécifié
        2. Création des tables et injection des données
        3. Création des vues via DBT
        4. Export des vues au format csv en local

    Parameters
    ----------
    profile : str
        Profile dbt à utiliser parmis ceux dans 'profiles.yml'.
    config : dict
        Metadata du profile (dans metadata.yml).
    db_config : dict
        Paramètres de configuration de la base DuckDB (dans 'profiles.yml').
    today : str
        Date du jour (format YYYY_MM_DD), utilisée dans le nommage des fichiers exportés.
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
        csv_delimiters=get_csv_delimiters(config.get("files_to_download")),
    )

    # Remplissage des tables de la base DuckDB
    ddb_loader.connect()

    if os.listdir(config["local_directory_input"]) and os.listdir(
        config["create_table_directory"]
    ):
        ddb_loader.run()
    else:
        logger.error(
            "❌ Aucun moyen de remplir la base DuckDB n'a été trouvé.\n"
            f"- Répertoires vides :\n"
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
        ddb_loader.export_csv(
            build_output_files(
                config["files_to_upload"], today, config.get("remote_directory_output")
            )
        )
    else:
        logger.error(f"❌ Base {db_config['path']} vide ")
    ddb_loader.close()


def local_project_pipeline_with_sftp(
    profile: str,
    config: dict,
    db_config: dict,
    today: str,
    download_inputs: bool = True,
    use_sftp: bool = False,
    dry_run_upload: bool = False,
):
    """
    Pipeline exécutée pour un projet (différent de Staging) en local, indépendante de Staging :
    les fichiers d'input nécessaires sont récupérés directement sur le SFTP et chargés dans
    la base DuckDB du projet. Les exports peuvent être déposés sur le SFTP.
    Toute erreur bloquante lève une exception (code retour non nul pour les relances cron).
    Etapes:
        1. (Optionnel) Téléchargement des fichiers 'files_to_download' depuis le SFTP vers
           'local_directory_input', puis déchiffrement des fichiers .gpg
        2. Création des tables ('create_table_directory') et injection des csv dans la base
           DuckDB du projet (les données existantes sont remplacées), puis historisation de la
           date des fichiers d'input dans 'input_files_date'
        3. Création des vues et tests via DBT
        4. Export des vues 'files_to_upload' en csv : '<prefix>_<YYYYMMDD>.csv' si l'option
           'prefix' est renseignée, 'sa_<csv>_<YYYY_MM_DD>.csv' sinon (date du jour)
        5. (Optionnel) Dépôt des csv sur le SFTP dans 'remote_dir' de la vue
           (sinon 'remote_directory_output')

    Parameters
    ----------
    profile : str
        Profile dbt à utiliser parmis ceux dans 'profiles.yml'.
    config : dict
        Metadata du profile (dans metadata.yml).
    db_config : dict
        Paramètres de configuration de la base DuckDB (dans 'profiles.yml').
    today : str
        Date du jour (format YYYY_MM_DD), utilisée dans le nommage des fichiers exportés.
    download_inputs : bool, optional
        Télécharge les fichiers d'input depuis le SFTP, by default True.
        Si False, les csv déjà présents dans 'local_directory_input' sont utilisés.
    use_sftp : bool, optional
        Dépose les fichiers exportés sur le SFTP, by default False.
    dry_run_upload : bool, optional
        Simule le dépôt SFTP sans envoyer les fichiers, by default False.
    """
    sql_folder = config.get("create_table_directory", "output_sql/")
    csv_folder_input = config.get("local_directory_input", "input/")
    csv_folder_output = config.get("local_directory_output", "output/")
    db_path = db_config["path"]
    files_to_download = config.get("files_to_download")

    # 1. Téléchargement des fichiers d'input depuis le SFTP
    if download_inputs:
        if not files_to_download:
            raise ValueError(
                f"Aucun fichier 'files_to_download' défini pour le profil {profile} "
                "dans metadata.yml (utiliser --skip-download pour charger les csv locaux)."
            )
        logger.info(
            f"Téléchargement de {len(files_to_download)} fichier(s) d'input depuis le SFTP"
        )
        fetch_latest_inputs(csv_folder_input, files_to_download)
        decrypt_gpg_files(csv_folder_input, files_to_download)
    else:
        logger.info(f"Téléchargement désactivé : utilisation des csv de {csv_folder_input}")

    if not any(Path(csv_folder_input).glob("*.csv")) or not any(
        Path(sql_folder).glob("*.sql")
    ):
        raise FileNotFoundError(
            "Aucun moyen de remplir la base DuckDB n'a été trouvé, répertoires vides :\n"
            f"    > .csv : {csv_folder_input}\n"
            f"    > .sql : {sql_folder}"
        )

    # 2. Remplissage de la base DuckDB du projet (données remplacées à chaque exécution)
    ddb_loader = DuckDBPipeline(
        db_config=db_config,
        sql_folder=sql_folder,
        csv_folder_input=csv_folder_input,
        csv_folder_output=csv_folder_output,
        overwrite=True,
        csv_delimiters=get_csv_delimiters(files_to_download),
    )
    ddb_loader.connect()
    try:
        ddb_loader.run()
        # Date des fichiers source (si récupérés depuis le SFTP)
        record_input_files_date(ddb_loader.conn, csv_folder_input)
        duckdb_empty = ddb_loader.is_duckdb_empty()
    finally:
        ddb_loader.close()

    if duckdb_empty:
        raise RuntimeError(f"Base {db_path} vide après chargement")

    # 3. Création des vues et tests
    dbt_exec("run", profile, "local", config["models_directory"], ".")
    dbt_exec("test", profile, "local", config["models_directory"], ".")

    # 4. Export des vues (nom et répertoire SFTP définis dans 'files_to_upload')
    output_files = build_output_files(
        config["files_to_upload"], today, config.get("remote_directory_output")
    )

    failed_exports = []
    ddb_loader.connect()
    try:
        for output_file in output_files:
            try:
                ddb_loader.export_view_to_csv(
                    output_file.view_name,
                    os.path.join(csv_folder_output, output_file.filename),
                )
            except Exception as e:
                logger.error(f"❌ Échec de l'export de {output_file.view_name} : {e}")
                failed_exports.append(output_file.view_name)
    finally:
        ddb_loader.close()

    if failed_exports:
        raise RuntimeError(f"Export csv en échec pour : {failed_exports}")
    logger.info(f"{len(output_files)} fichier(s) exporté(s) dans {csv_folder_output}")

    # 5. Dépôt SFTP (optionnel)
    if not use_sftp:
        logger.info("Dépôt SFTP désactivé : fichiers disponibles uniquement en local.")
        return

    logger.info("Dépôt SFTP simulé (dry-run)." if dry_run_upload else "Dépôt des fichiers sur le SFTP.")
    SFTPSync(download_folder=csv_folder_input).upload_file_to_sftp(
        output_files,
        csv_folder_output,
        dry_run=dry_run_upload,
        strict=True,
    )
