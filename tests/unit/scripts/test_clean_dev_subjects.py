from scripts import clean_dev_subjects as c


def test_stale_lists_every_subject_the_contracts_do_not_declare(tmp_path):
    for version, subject in (("v1", "wiki.a.v1"), ("v2", "wiki.a.v2")):
        folder = tmp_path / "wiki.a" / version
        folder.mkdir(parents=True)
        (folder / "contract.yaml").write_text(
            f"customProperties:\n  - property: registrySubject\n    value: {subject}\n"
        )
    live = ["m13-x.v1", "wiki.a.v1", "wiki.a.v2", "drill-1.raw", "wiki.a.v3"]
    assert c.stale(live, tmp_path) == ["m13-x.v1", "drill-1.raw", "wiki.a.v3"]
