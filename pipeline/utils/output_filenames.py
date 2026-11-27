# === Packages ===
import logging
from dataclasses import dataclass

# === Logger du module ===
logger = logging.getLogger(__name__)


# === Classe ===
@dataclass(frozen=True)
class OutputFile:
    """Fichier exporté à partir d'une vue (entrée de 'files_to_upload' de metadata.yml)."""

    view_name: str
    filename: str
    remote_dir: str | None


# === Fonctions ===
def build_output_files(
    files_to_upload: dict | None,
    today: str,
    default_remote_dir: str | None = None,
) -> list[OutputFile]:
    """
    Détermine le nom et le répertoire SFTP de chaque fichier exporté à partir de 'files_to_upload'.

    Formats acceptés dans metadata.yml :
        files_to_upload:
          vue_1: nom_csv              # -> sa_<nom_csv>_<YYYY_MM_DD>.csv
          vue_2:
            prefix: siicea            # optionnel -> siicea_<YYYYMMDD>.csv
                                      #   (sinon sa_<vue>_<YYYY_MM_DD>.csv)
            remote_dir: /HELIOS/SIICEA  # optionnel, sinon 'remote_directory_output'

    Parameters
    ----------
    files_to_upload : dict | None
        Entrée 'files_to_upload' du profil dans metadata.yml.
    today : str
        Date du jour au format YYYY_MM_DD.
    default_remote_dir : str | None, optional
        Répertoire SFTP par défaut ('remote_directory_output'), by default None.

    Returns
    -------
    list[OutputFile]
        Fichiers à exporter (vue, nom du fichier, répertoire SFTP).

    Raises
    ------
    ValueError
        Si une entrée n'est ni une chaine, ni un dictionnaire.
    """
    today_compact = today.replace("_", "")
    output_files = []

    for view_name, options in (files_to_upload or {}).items():
        if isinstance(options, str):
            prefix, remote_dir, csv_name = None, None, options
        elif options is None or isinstance(options, dict):
            options = options or {}
            prefix = options.get("prefix")
            remote_dir = options.get("remote_dir")
            csv_name = view_name
        else:
            raise ValueError(
                f"Format invalide pour '{view_name}' dans files_to_upload : {options!r}"
            )

        if prefix:
            filename = f"{prefix}_{today_compact}.csv"
        else:
            filename = f"sa_{csv_name}_{today}.csv"

        output_file = OutputFile(view_name, filename, remote_dir or default_remote_dir)
        logger.info(f"{view_name} → {filename} (SFTP : {output_file.remote_dir})")
        output_files.append(output_file)

    return output_files
