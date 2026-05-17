from relp_producers.main import parse_args


def test_parse_args_uses_default_config() -> None:
    args = parse_args([])

    assert args.config == "configs/dev.yaml"


def test_parse_args_accepts_custom_config() -> None:
    args = parse_args(["--config", "configs/dev.yaml"])

    assert args.config == "configs/dev.yaml"