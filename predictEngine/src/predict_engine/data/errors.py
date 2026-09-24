class SourceContractError(ValueError):
    """Input source violated a stable predictEngine data contract."""

    def __init__(self, code: str) -> None:
        self.code = code
        super().__init__(code)
