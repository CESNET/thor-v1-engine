class FactStoreError(Exception):
    pass


class FactOverwriteError(FactStoreError):
    pass


class FactNotFoundError(FactStoreError):
    pass


class InvalidPathError(FactStoreError):
    pass


class DomainNotEnlistedError(FactStoreError):
    pass


class ReenlistError(FactStoreError):
    pass
