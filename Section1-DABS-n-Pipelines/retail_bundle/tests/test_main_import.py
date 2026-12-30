def test_main_entry_point_imports():
    from retail_bundle.main import main
    assert callable(main)
