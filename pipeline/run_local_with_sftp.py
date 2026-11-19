"""
Pipeline locale (DuckDB) avec export daté et dépôt SFTP optionnel.

Usage (depuis le répertoire du projet anais_<Nom_projet>) :
    # Staging : chargement des inputs + dbt
    uv run -m pipeline.run_local_with_sftp --env local --profile Staging

    # Projet (indépendant de Staging) : téléchargement des inputs depuis le SFTP + export local
    uv run -m pipeline.run_local_with_sftp --env local --profile Helios

    # Projet : export + dépôt SFTP (ou simulation avec --dry-run-upload)
    uv run -m pipeline.run_local_with_sftp --env local --profile Helios --use-sftp

    # Projet : sans téléchargement, à partir des csv déjà présents en local
    uv run -m pipeline.run_local_with_sftp --env local --profile Helios --skip-download
"""

# === Packages ===
import argparse

# === Modules ===
from pipeline.orchestration.pipeline_orchestration import (
    local_project_pipeline_with_sftp,
    local_staging_pipeline,
)
from pipeline.utils.config import PROFILE_CHOICE, setup_config
from pipeline.utils.logging_management import configure_logging

# === Constantes ===
ENV_CHOICE = ["local"]  # Seul l'environnement local est supporté


# === Fonctions ===
def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Pipeline locale avec dépôt SFTP optionnel"
    )
    parser.add_argument(
        "--env",
        choices=ENV_CHOICE,
        default=ENV_CHOICE[0],
        help="Environnement d'exécution (seul 'local' est supporté)",
    )
    parser.add_argument(
        "--profile",
        choices=PROFILE_CHOICE,
        default="Helios",
        help="Profile dbt d'exécution",
    )
    parser.add_argument(
        "--skip-download",
        action="store_true",
        help=(
            "Projet : ne télécharge pas les fichiers 'files_to_download' depuis le SFTP "
            "et utilise les csv déjà présents dans le répertoire d'input"
        ),
    )
    parser.add_argument(
        "--use-sftp",
        action="store_true",
        help="Dépose les fichiers exportés sur le SFTP (identifiants dans le .env)",
    )
    parser.add_argument(
        "--dry-run-upload",
        action="store_true",
        help="Simule le dépôt SFTP final sans déposer les fichiers",
    )
    args = parser.parse_args(argv)
    if args.dry_run_upload and not args.use_sftp:
        parser.error("--dry-run-upload requires --use-sftp")
    return args


def main(argv: list[str] | None = None):
    args = parse_args(argv)

    logger = configure_logging(f"{args.env}_sftp", console=True)
    config_var = setup_config({"env": args.env, "profile": args.profile})

    if args.use_sftp:
        sftp_status = "activé (dry-run)" if args.dry_run_upload else "activé"
    else:
        sftp_status = "désactivé (export local uniquement)"
    logger.info(
        f"Lancement de la pipeline locale - profile={args.profile} - "
        f"SFTP {sftp_status} - base={config_var['db_config']['path']}"
    )

    if args.profile == "Staging":
        if args.use_sftp:
            logger.warning("--use-sftp ignoré pour le profil Staging (aucun export).")
        local_staging_pipeline(
            args.profile, config_var["config"], config_var["db_config"]
        )
    else:
        local_project_pipeline_with_sftp(
            profile=args.profile,
            config=config_var["config"],
            db_config=config_var["db_config"],
            today=config_var["today"],
            download_inputs=not args.skip_download,
            use_sftp=args.use_sftp,
            dry_run_upload=args.dry_run_upload,
        )
    logger.info("Pipeline terminée avec succès.")


# === Exécution ===
if __name__ == "__main__":
    main()
