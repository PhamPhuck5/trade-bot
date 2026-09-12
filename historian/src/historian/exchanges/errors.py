"""Stable exchange-boundary errors that never contain source payloads."""


class ExchangeError(RuntimeError):
    def __init__(self, code: str) -> None:
        self.code = code
        super().__init__(code)


class ProviderConfigError(ExchangeError):
    pass


class SourceContractError(ExchangeError):
    pass


class SourceUnavailable(ExchangeError):
    pass
