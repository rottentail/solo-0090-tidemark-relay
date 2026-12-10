from .catalog import Catalog
from .coordinator import Coordinator
from .verify import VerifyLedger


class Relay:
    def __init__(self, archive, profile):
        self.catalog = Catalog(archive)
        self.control = Coordinator(profile)
        self.verify = VerifyLedger(self.catalog)
