# === Packages ===
import logging
import os
from datetime import date, datetime

import duckdb

# === Constantes ===
INPUT_FILES_DATE_TABLE = "input_files_date"

# Vue Helios -> (type de fichier d'input dans input_files_date, préfixe du fichier de sortie)
DEFAULT_VIEW_MAPPING: dict[str, tuple[str, str]] = {
    "helios__sivss": ("sivss", "sivss"),
    "helios__sirec": ("sirec", "sirec"),
    "helios__missions": ("siicea_missions_real", "siicea"),
}

# === Logger du module ===
logger = logging.getLogger(__name__)


# === Classe ===
class OutputFilenameGenerator:
    def __init__(
        self,
        staging_db_path: str,
        view_mapping: dict[str, tuple[str, str]] | None = None,
    ):
        """
        Génère le nom des fichiers de sortie à partir de la date des fichiers d'input,
        stockée par la pipeline Staging dans la table 'input_files_date'.
        Exemple : helios__sivss -> sivss_20251007.csv

        Parameters
        ----------
        staging_db_path : str
            Chemin de la base DuckDB Staging.
        view_mapping : dict[str, tuple[str, str]] | None, optional
            {nom de la vue: (type de fichier d'input, préfixe du fichier de sortie)},
            by default DEFAULT_VIEW_MAPPING.
        """
        self.staging_db_path = staging_db_path
        self.view_mapping = view_mapping or DEFAULT_VIEW_MAPPING
        self.file_dates: dict[str, date] | None = None  # chargé à la demande

    def query_input_file_dates(self) -> dict[str, date]:
        """
        Récupère, pour chaque type de fichier, la date du dernier fichier d'input ingéré.

        Returns
        -------
        dict[str, date]
            {type de fichier: date extraite}. Vide si la base ou la table est absente.
        """
        if not os.path.exists(self.staging_db_path):
            logger.warning(f"⚠️ Base Staging introuvable : {self.staging_db_path}")
            return {}

        file_types = sorted({file_type for file_type, _ in self.view_mapping.values()})
        try:
            with duckdb.connect(self.staging_db_path, read_only=True) as conn:
                table_exists = conn.execute(
                    "SELECT COUNT(*) FROM information_schema.tables WHERE table_name = ?",
                    [INPUT_FILES_DATE_TABLE],
                ).fetchone()[0]
                if not table_exists:
                    logger.warning(
                        f"⚠️ Table {INPUT_FILES_DATE_TABLE} absente de la base Staging"
                    )
                    return {}

                rows = conn.execute(
                    f"""
                    SELECT file_type, extracted_date
                    FROM {INPUT_FILES_DATE_TABLE}
                    WHERE file_type IN (SELECT UNNEST(?::VARCHAR[]))
                    QUALIFY ROW_NUMBER() OVER (
                        PARTITION BY file_type ORDER BY ingestion_timestamp DESC
                    ) = 1
                    """,
                    [file_types],
                ).fetchall()
        except Exception as e:
            logger.error(f"❌ Échec de la lecture des dates des fichiers d'input : {e}")
            return {}

        file_dates = dict(rows)
        for file_type, extracted_date in file_dates.items():
            logger.info(f"📅 Date du fichier d'input {file_type} : {extracted_date}")
        return file_dates

    def get_filename_for_view(self, view_name: str, fallback_to_current: bool = True) -> str:
        """
        Renvoie le nom du fichier de sortie d'une vue.

        Parameters
        ----------
        view_name : str
            Nom de la vue dbt (ex: 'helios__sivss').
        fallback_to_current : bool, optional
            Utilise la date du jour si la date d'input est inconnue, by default True.
            Sinon, renvoie 'test_<préfixe>_<YYYY_MM_DD>.csv'.

        Returns
        -------
        str
            Nom du fichier de sortie.
        """
        if self.file_dates is None:
            self.file_dates = self.query_input_file_dates()

        file_type, prefix = self.view_mapping.get(view_name, (None, view_name))
        extracted_date = self.file_dates.get(file_type)

        if extracted_date:
            return f"{prefix}_{extracted_date.strftime('%Y%m%d')}.csv"
        if fallback_to_current or file_type is None:
            return f"{prefix}_{datetime.now().strftime('%Y%m%d')}.csv"
        return f"test_{prefix}_{datetime.now().strftime('%Y_%m_%d')}.csv"

    def generate_filenames(self, use_current_date_fallback: bool = True) -> dict[str, str]:
        """
        Génère le nom des fichiers de sortie de toutes les vues connues.

        Parameters
        ----------
        use_current_date_fallback : bool, optional
            Utilise la date du jour si la date d'input est inconnue, by default True.

        Returns
        -------
        dict[str, str]
            {nom de la vue: nom du fichier}, ex: {'helios__sivss': 'sivss_20251007.csv'}.
        """
        self.file_dates = self.query_input_file_dates()

        filenames = {}
        for view_name, (file_type, _) in self.view_mapping.items():
            filename = self.get_filename_for_view(view_name, use_current_date_fallback)
            origin = "date du fichier d'input" if file_type in self.file_dates else "date du jour"
            log = logger.info if file_type in self.file_dates else logger.warning
            log(f"{view_name} → {filename} ({origin})")
            filenames[view_name] = filename
        return filenames
