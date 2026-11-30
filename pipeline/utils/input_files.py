# === Packages ===
import argparse
import json
import logging
import os
import re
import subprocess
from datetime import date, datetime
from pathlib import Path

from dotenv import load_dotenv

# === Modules ===
from pipeline.utils.config import METADATA_YML, PROFILE_CHOICE
from pipeline.utils.load_yml import load_metadata_YAML
from pipeline.utils.logging_management import configure_logging
from pipeline.utils.sftp_sync import SFTPSync

# === Constantes ===
SOURCE_FILENAMES_JSON = "_source_filenames.json"
INPUT_FILES_DATE_TABLE = "input_files_date"

# Formats de date reconnus dans les noms de fichiers source
DATE_PATTERNS = [
    # YYYYMMDD, éventuellement suivi d'une heure (YYYYMMDDHHMMSS)
    (re.compile(r"(?<!\d)(\d{4})(\d{2})(\d{2})"), "%Y%m%d"),
    (re.compile(r"(?<!\d)(\d{4})[-_.](\d{2})[-_.](\d{2})(?!\d)"), "%Y%m%d"),
    (re.compile(r"(?<!\d)(\d{2})[-_.](\d{2})[-_.](\d{4})(?!\d)"), "%d%m%Y"),
]

# === Logger du module ===
logger = logging.getLogger(__name__)


# === Fonctions ===
def clean_input_dir(input_dir: str | Path):
    """Supprime les fichiers .csv et .gpg du répertoire d'input (non récursif)."""
    for path in Path(input_dir).glob("*"):
        if path.is_file() and path.suffix.lower() in (".csv", ".gpg"):
            path.unlink()
            logger.info(f"Supprimé : {path}")


def fetch_latest_inputs(
    input_dir: str | Path, files_to_fetch: list[dict[str, str]]
) -> dict[str, str]:
    """
    Télécharge la dernière version de chaque fichier d'input depuis le SFTP
    et enregistre la correspondance des noms dans '_source_filenames.json'.

    Parameters
    ----------
    input_dir : str | Path
        Répertoire local de destination.
    files_to_fetch : list[dict[str, str]]
        Fichiers à télécharger ('files_to_download' de metadata.yml).

    Returns
    -------
    dict[str, str]
        {nom de fichier local: nom du fichier source sur le SFTP}.

    Raises
    ------
    FileNotFoundError
        Si un fichier est introuvable sur le SFTP.
    """
    source_filenames = SFTPSync(download_folder=str(input_dir)).download_all(
        files_to_fetch, strict=True
    )
    mapping_file = Path(input_dir) / SOURCE_FILENAMES_JSON
    mapping_file.write_text(
        json.dumps(source_filenames, indent=2, ensure_ascii=False), encoding="utf-8"
    )
    logger.info(f"Correspondance des noms de fichiers enregistrée : {mapping_file}")
    return source_filenames


def decrypt_gpg_files(input_dir: str | Path, files_to_download: list[dict[str, str]]):
    """
    Déchiffre les fichiers .gpg déclarés dans 'files_to_download' (fichier.csv.gpg -> fichier.csv).
    La passphrase est lue dans la variable d'environnement indiquée par l'option
    'gpg_passphrase_env' du fichier. Les fichiers absents du répertoire sont ignorés.

    Parameters
    ----------
    input_dir : str | Path
        Répertoire contenant les fichiers téléchargés.
    files_to_download : list[dict[str, str]]
        'files_to_download' de metadata.yml.

    Raises
    ------
    ValueError
        Si 'gpg_passphrase_env' n'est pas renseigné pour un fichier .gpg ou si la variable
        d'environnement n'est pas définie.
    subprocess.CalledProcessError
        Si le déchiffrement échoue.
    """
    load_dotenv()
    for item in files_to_download or []:
        if not item["file"].lower().endswith(".gpg"):
            continue

        gpg_file = Path(input_dir) / item["file"]
        if not gpg_file.exists():
            logger.warning(f"⚠️ Fichier chiffré absent, déchiffrement ignoré : {gpg_file}")
            continue

        output_file = gpg_file.with_suffix("")
        env_name = item.get("gpg_passphrase_env")
        if not env_name:
            raise ValueError(
                f"Option 'gpg_passphrase_env' manquante dans files_to_download pour {item['file']}"
            )
        passphrase = os.getenv(env_name)
        if not passphrase:
            raise ValueError(f"Variable d'environnement {env_name} non définie")

        logger.info(f"Déchiffrement : {gpg_file} → {output_file}")
        # Passphrase transmise via stdin pour ne pas apparaître dans la liste des processus
        try:
            subprocess.run(
                [
                    "gpg", "--batch", "--yes", "--pinentry-mode", "loopback",
                    "--passphrase-fd", "0",
                    "--output", str(output_file),
                    "--decrypt", str(gpg_file),
                ],
                input=passphrase,
                text=True,
                check=True,
                capture_output=True,
            )
        except subprocess.CalledProcessError as e:
            logger.error(
                f"❌ Échec du déchiffrement de {gpg_file} (gpg code {e.returncode}) :\n"
                f"{(e.stderr or '').strip()}"
            )
            raise


def file_type_from_local_name(local_filename: str) -> str:
    """'sa_siicea_missions_real.csv.gpg' -> 'siicea_missions_real'"""
    name = local_filename
    for suffix in (".gpg", ".csv"):
        name = name.removesuffix(suffix)
    return name.removeprefix("sa_")


def extract_date_from_filename(filename: str) -> date | None:
    """Extrait la première date valide (YYYYMMDD, YYYY-MM-DD, DD-MM-YYYY...) d'un nom de fichier."""
    for pattern, fmt in DATE_PATTERNS:
        for match in pattern.finditer(filename):
            try:
                parsed = datetime.strptime("".join(match.groups()), fmt).date()
            except ValueError:
                continue
            if 2000 <= parsed.year <= 2100:
                return parsed
    return None


def record_input_files_date(conn, input_dir: str | Path) -> int:
    """
    Historise dans la table 'input_files_date' la date des fichiers d'input,
    extraite des noms de fichiers source listés dans '_source_filenames.json'.
    Ne fait rien si ce fichier est absent (fichiers déposés manuellement).

    Parameters
    ----------
    conn : duckdb.DuckDBPyConnection
        Connexion à la base DuckDB (Staging ou projet).
    input_dir : str | Path
        Répertoire d'input contenant '_source_filenames.json'.

    Returns
    -------
    int
        Nombre de lignes insérées.
    """
    mapping_file = Path(input_dir) / SOURCE_FILENAMES_JSON
    if not mapping_file.exists():
        logger.info(f"{mapping_file} absent : table {INPUT_FILES_DATE_TABLE} non alimentée.")
        return 0

    source_filenames: dict[str, str] = json.loads(mapping_file.read_text(encoding="utf-8"))
    ingestion_timestamp = datetime.now()
    rows = []
    for local_filename, source_filename in source_filenames.items():
        extracted_date = extract_date_from_filename(source_filename)
        if extracted_date is None:
            logger.warning(f"⚠️ Aucune date trouvée dans le nom de fichier {source_filename}")
            continue
        rows.append(
            (
                file_type_from_local_name(local_filename),
                source_filename,
                extracted_date,
                ingestion_timestamp,
            )
        )

    conn.execute(f"""
        CREATE TABLE IF NOT EXISTS {INPUT_FILES_DATE_TABLE} (
            file_type VARCHAR,
            source_filename VARCHAR,
            extracted_date DATE,
            ingestion_timestamp TIMESTAMP
        )
    """)
    if rows:
        conn.executemany(
            f"INSERT INTO {INPUT_FILES_DATE_TABLE} VALUES (?, ?, ?, ?)", rows
        )
    logger.info(f"✅ {len(rows)} date(s) de fichiers d'input enregistrée(s).")
    return len(rows)


def main():
    """
    Récupération des fichiers d'input d'un profil : nettoyage, téléchargement, déchiffrement.
    Les fichiers et le répertoire sont lus dans metadata.yml ('files_to_download', 'local_directory_input').
    """
    parser = argparse.ArgumentParser(
        description="Télécharge (et déchiffre) les derniers fichiers d'input d'un profil depuis le SFTP"
    )
    parser.add_argument(
        "--profile",
        choices=PROFILE_CHOICE,
        required=True,
        help="Profil de metadata.yml dont on récupère les 'files_to_download'",
    )
    parser.add_argument(
        "--input-dir",
        default=None,
        help="Répertoire local de destination, by default 'local_directory_input' du profil",
    )
    parser.add_argument(
        "--clean", action="store_true", help="Supprime les .csv/.gpg existants avant téléchargement"
    )
    parser.add_argument(
        "--skip-decrypt", action="store_true", help="Ne déchiffre pas les fichiers .gpg"
    )
    args = parser.parse_args()

    configure_logging("fetch_inputs", console=True)
    config = load_metadata_YAML(METADATA_YML, args.profile, ".")
    files_to_download = config.get("files_to_download")
    if not files_to_download:
        raise ValueError(
            f"Aucun fichier 'files_to_download' défini pour le profil {args.profile} dans {METADATA_YML}"
        )
    input_dir = args.input_dir or config.get("local_directory_input", "input/")
    Path(input_dir).mkdir(parents=True, exist_ok=True)

    if args.clean:
        clean_input_dir(input_dir)
    fetch_latest_inputs(input_dir, files_to_download)
    if not args.skip_decrypt:
        decrypt_gpg_files(input_dir, files_to_download)
    logger.info("Récupération des fichiers d'input terminée.")


if __name__ == "__main__":
    main()
