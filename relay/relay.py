from .catalog import Catalog
from .coordinator import Coordinator


class Relay:
    def __init__(self, archive, profile):
        self.catalog = Catalog(archive)
        self.control = Coordinator(profile)
