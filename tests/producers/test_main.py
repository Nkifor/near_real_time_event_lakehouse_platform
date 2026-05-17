from relp_producers.main import main


def test_main_prints_installation_message(capsys) -> None:
    main()

    captured = capsys.readouterr()

    assert captured.out == "RELP producer package is installed correctly.\n"
    assert captured.err == ""