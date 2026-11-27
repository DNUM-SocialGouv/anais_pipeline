# Packages
import datetime
import logging
import os
import posixpath
import re
from stat import S_ISDIR

from dotenv import load_dotenv
from paramiko import AutoAddPolicy, SFTPAttributes, SSHClient

# Modules
from pipeline.utils.config import env_var, setup_config
from pipeline.utils.csv_management import TransformExcel
from pipeline.utils.logging_management import configure_logging
from pipeline.utils.output_filenames import OutputFile

# === Logger du module ===
logger = logging.getLogger(__name__)

def _first_env(*names: str) -> str | None:
    """Renvoie la première variable d'environnement non vide parmi `names`."""
    for name in names:
        value = os.getenv(name)
        if value:
            return value
    return None


# Classe SFTPSync
class SFTPSync:
    def __init__(self, download_folder: str):
        """
        Connexion au SFTP pour la récupération et l'upload de fichier.

        Variables d'environnement (.env) :
            - SFTP_HOST, SFTP_PORT (2222 par défaut), SFTP_USERNAME
            - Authentification par clé : SFTP_PRIVATE_KEY_PATH (ou SFTP_PRIVATE_KEY)
              et éventuellement SFTP_PRIVATE_KEY_PASSPHRASE (ou SFTP_KEY_PASSPHRASE)
            - Authentification par mot de passe : SFTP_PASSWORD
        La clé privée est prioritaire sur le mot de passe.
        """
        load_dotenv()
        self.host = os.getenv("SFTP_HOST")
        self.port = int(os.getenv("SFTP_PORT") or 2222)
        self.username = os.getenv("SFTP_USERNAME")
        self.password = os.getenv("SFTP_PASSWORD") or None
        self.download_folder = download_folder  # from metadata.yml
        private_key = _first_env("SFTP_PRIVATE_KEY_PATH", "SFTP_PRIVATE_KEY")
        self.private_key = os.path.expanduser(private_key) if private_key else None
        self.private_key_passphrase = _first_env(
            "SFTP_PRIVATE_KEY_PASSPHRASE", "SFTP_KEY_PASSPHRASE"
        )

        os.makedirs(self.download_folder, exist_ok=True)

    def connect(self):
        """Initialisation de la connexion SFTP (clé privée si fournie, sinon mot de passe)."""
        missing = [
            name
            for name, value in (("SFTP_HOST", self.host), ("SFTP_USERNAME", self.username))
            if not value
        ]
        if not (self.private_key or self.password):
            missing.append("SFTP_PRIVATE_KEY_PATH ou SFTP_PASSWORD")
        if missing:
            raise RuntimeError(
                f"Configuration SFTP incomplète, variable(s) manquante(s) : {', '.join(missing)}"
            )
        if self.private_key and not os.path.exists(self.private_key):
            raise FileNotFoundError(f"Clé privée SFTP introuvable : {self.private_key}")

        try:
            self.client = SSHClient()

            # Pour éviter les erreurs si la clé du serveur n'est pas encore connue.
            # En production, il est préférable d'utiliser load_system_host_keys().
            self.client.set_missing_host_key_policy(AutoAddPolicy())

            # Paramiko détecte lui-même le type de clé (RSA, Ed25519, ECDSA).
            self.client.connect(
                hostname=self.host,
                port=self.port,
                username=self.username,
                key_filename=self.private_key,
                passphrase=self.private_key_passphrase,
                password=None if self.private_key else self.password,
                look_for_keys=False,
                allow_agent=False,
            )

            self.sftp = self.client.open_sftp()

            auth = "clé privée" if self.private_key else "mot de passe"
            logger.info(f"Connexion SFTP établie ({auth}).")

        except Exception as e:
            logger.error(f"Erreur de connexion SFTP : {e}")
            raise

    def sftp_dir_exists(self, path: str) -> bool:
        """
        Vérifie l'existence d'un répertoire SFTP.

        Parameters
        ----------
        path : str
            Répertoire à vérifier.

        Returns
        -------
        bool
            True si le répertoire existe, False sinon
        """
        try:
            self.sftp.chdir(path)
            return True
        except IOError:
            return False

    def get_latest_file(
        self, remote_dir: str, keyword: str, suffix: str | None = None
    ) -> SFTPAttributes | None:
        """
        Sur le SFTP, récupère le fichier le plus récent contenant la chaine de caractère définie.

        Parameters
        ----------
        remote_dir : str
            Répertoire du fichier à trouver sur le SFTP.
        keyword : str
            Chaine de caractère présente dans le nom du fichier.
        suffix : str | None, optional
            Extension obligatoire du fichier (ex: ".gpg", ".csv").
            Si None, tous les fichiers sauf les ".gpg" sont acceptés.

        Returns
        -------
        Optional[SFTPAttributes]
            Fichier le plus récent contenant la chaine de caractère.
        """
        try:
            files = self.sftp.listdir_attr(remote_dir)
            if suffix:
                matching_files = [
                    f for f in files if keyword in f.filename and f.filename.endswith(suffix)
                ]
            else:
                matching_files = [
                    f for f in files if keyword in f.filename and not f.filename.endswith(".gpg")
                ]
            if not matching_files:
                logger.warning(
                    f"Aucun fichier correspondant à '{keyword}' dans {remote_dir}"
                )
                return None
            return max(matching_files, key=lambda f: f.st_mtime)
        except FileNotFoundError:
            logger.warning(f"Dossier introuvable : {remote_dir}")
            return None

    def resolve_last_date_directory(self, remote_dir: str) -> str:
        """
        Remplace '<last_date>' par le sous-répertoire le plus récent
        au format YYYYmmdd.

        Exemple
        -------
        '/SCN_BDD/CERTELEC_DC/input/<last_date>'
        ->
        '/SCN_BDD/CERTELEC_DC/input/20260605'
        """
        if "<last_date>" not in remote_dir:
            return remote_dir

        parent_dir = posixpath.dirname(remote_dir)

        try:
            entries = self.sftp.listdir_attr(parent_dir)

            date_dirs = [
                entry.filename
                for entry in entries
                if (S_ISDIR(entry.st_mode) and re.fullmatch(r"\d{8}", entry.filename))
            ]

            if not date_dirs:
                raise FileNotFoundError(
                    f"Aucun dossier au format YYYYmmdd trouvé dans {parent_dir}"
                )

            latest_dir = max(date_dirs)

            resolved = remote_dir.replace("<last_date>", latest_dir)

            logger.info(f"Répertoire <last_date> résolu : {resolved}")

            return resolved

        except Exception as e:
            logger.error(f"Impossible de résoudre <last_date> dans {remote_dir} : {e}")
            raise

    def download_file(self, remote_dir: str, local_path: str, strict: bool = False):
        """
        Récupère un fichier spécifié depuis le SFTP vers le répertoire local.

        Parameters
        ----------
        remote_dir : str
            Répertoire du fichier à récupérer sur le SFTP.
        local_path : str
            Répertoire local.
        strict : bool, optional
            Lève l'exception en cas d'échec au lieu de la journaliser, by default False.
        """
        try:
            self.sftp.get(remote_dir, local_path)
            logger.info(f"Téléchargé : {remote_dir} → {local_path}")
        except Exception as e:
            logger.error(f"Échec du téléchargement {remote_dir} : {e}")
            if strict:
                raise

    def download_all(
        self, files_list: list[dict[str, str]], strict: bool = False
    ) -> dict[str, str]:
        """
        Téléchargement de tous les fichiers indiqués dans files_list, depuis le SFTP.
        Les fichiers sont enregistrés dans le répertoire local sous le nom indiqué.

        Parameters
        ----------
        files_list : List[Dict[str, str]]
            Listes des fichiers à télécharger contenant :
             - path : répertoire dans lequel trouver le fichier
             - keyword : chaine de caractère à trouver dans le nom du fichier
             - file : nom du fichier en sortie
             - suffix (optionnel) : extension obligatoire du fichier distant (ex: ".gpg")
        strict : bool, optional
            Si True, un fichier introuvable ou un téléchargement en échec lève une erreur
            (utile pour les relances automatiques), by default False.

        Returns
        -------
        dict[str, str]
            Correspondance {nom de fichier local: nom du fichier source sur le SFTP}.
        """
        self.connect()
        source_filenames: dict[str, str] = {}

        try:
            # Boucle parcourant chaque fichier à télécharger
            for item in files_list:
                keyword = item["keyword"]
                local_filename = item["file"]
                remote_dir = self.resolve_last_date_directory(item["path"])

                logger.info(
                    f"Recherche du fichier contenant '{keyword}' dans {remote_dir}"
                )
                latest_file = self.get_latest_file(remote_dir, keyword, item.get("suffix"))

                if not latest_file:
                    if strict:
                        raise FileNotFoundError(
                            f"Aucun fichier trouvé pour keyword={keyword} "
                            f"suffix={item.get('suffix')} dans {remote_dir}"
                        )
                    continue

                remote_path = posixpath.join(remote_dir, latest_file.filename)
                mod_time = datetime.datetime.fromtimestamp(latest_file.st_mtime)
                local_path = os.path.join(self.download_folder, local_filename)
                logger.info(
                    f"Dernière version : {latest_file.filename} (modifié le {mod_time})"
                )

                # Gestion des fichiers au format excel (DIAMANT)
                if ".xlsx" in latest_file.filename:
                    local_xlsx_path = local_path.replace(".csv", ".xlsx")
                    self.download_file(remote_path, local_xlsx_path, strict)
                    TransformExcel(local_xlsx_path, local_path)
                # Autres fichiers (csv, gpg)
                else:
                    self.download_file(remote_path, local_path, strict)

                source_filenames[local_filename] = latest_file.filename
        finally:
            self.close()

        return source_filenames

    def upload_file_to_sftp(
        self,
        output_files: list[OutputFile],
        output_dir: str,
        dry_run: bool = False,
        strict: bool = False,
    ):
        """
        Exporte les vues enregistrées en csv du répertoire local au répertoire distant
        propre à chaque fichier ('remote_dir' de files_to_upload, sinon 'remote_directory_output').

        Parameters
        ----------
        output_files : list[OutputFile]
            Fichiers à déposer (cf. pipeline.utils.output_filenames.build_output_files).
        output_dir : str
            Répertoire dans lequels trouver les fichiers csv.
        dry_run : bool, optional
            Simule l'upload sans déposer les fichiers, by default False.
        strict : bool, optional
            Lève une erreur si au moins un fichier n'a pas pu être déposé, by default False.

        Raises
        ------
        ValueError
            Si aucun répertoire SFTP n'est défini pour un fichier.
        """
        missing_remote_dir = [f.view_name for f in output_files if not f.remote_dir]
        if missing_remote_dir:
            raise ValueError(
                "Aucun répertoire SFTP ('remote_dir' ou 'remote_directory_output') "
                f"défini pour : {missing_remote_dir}"
            )

        self.connect()
        failures: list[str] = []
        existing_dirs: dict[str, bool] = {}
        try:
            for output_file in output_files:
                file_name = output_file.filename
                remote_dir = output_file.remote_dir

                # Vérifie l'existence du répertoire distant (une seule fois par répertoire)
                if remote_dir not in existing_dirs:
                    existing_dirs[remote_dir] = self.sftp_dir_exists(remote_dir)
                    if not existing_dirs[remote_dir]:
                        logger.error(f"❌ Répertoire SFTP inexistant : {remote_dir}")
                if not existing_dirs[remote_dir]:
                    failures.append(file_name)
                    continue

                local_path = os.path.join(output_dir, file_name)
                remote_path = posixpath.join(remote_dir, file_name)

                # Vérifie l'existence du fichier csv dans output
                if not os.path.exists(local_path):
                    logger.warning(f"⚠️ Fichier introuvable : {local_path}")
                    failures.append(file_name)
                    continue

                if dry_run:
                    logger.info(f"[dry-run] Upload simulé : {local_path} → {remote_path}")
                    continue

                try:
                    self.sftp.put(local_path, remote_path)
                    logger.info(f"✅ Upload réussi: {file_name} → {remote_path}")
                except Exception as e:
                    logger.error(f"❌ Échec de l'upload {file_name} → {e}")
                    failures.append(file_name)
        finally:
            self.close()

        if failures and strict:
            raise RuntimeError(f"Upload SFTP incomplet, fichiers en échec : {failures}")

    def close(self):
        """Fermeture de la connexion SFTP."""

        if hasattr(self, "sftp"):
            self.sftp.close()

        if hasattr(self, "client"):
            self.client.close()

        logger.info("Connexion SFTP fermée.")


if __name__ == "__main__":
    logger = configure_logging("sftp")
    config_var = env_var()
    config_var = setup_config(config_var)

    sftp = SFTPSync(download_folder=config_var["config"]["local_directory_input"])
    sftp.download_all(config_var["config"]["files_to_download"])
