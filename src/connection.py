import os
from pathlib import Path

from dotenv import load_dotenv
from pyiceberg.catalog.rest import RestCatalog

load_dotenv(Path(__file__).parent / ".env")


def get_stage_catalog():
    return RestCatalog(
        "polaris_catalog",
        uri=os.environ["POLARIS_CATALOG_URI"],
        warehouse=os.environ["STAGE_WAREHOUSE"],
        credential=os.environ["STAGE_CREDENTIAL"],
        scope="PRINCIPAL_ROLE:ALL",
        **{"header.X-Iceberg-Access-Delegation": ""},
    )


def get_prod_catalog():
    return RestCatalog(
        "polaris_catalog",
        uri=os.environ["POLARIS_CATALOG_URI"],
        warehouse=os.environ["PROD_WAREHOUSE"],
        credential=os.environ["PROD_CREDENTIAL"],
        scope="PRINCIPAL_ROLE:ALL",
        **{"header.X-Iceberg-Access-Delegation": ""},
    )