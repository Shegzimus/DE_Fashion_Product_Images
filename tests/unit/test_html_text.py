from fashion_dataset.parse.html_text import html_to_text


def test_block_tags_become_line_breaks() -> None:
    html = "<p><strong>Wash Care</strong><br />Machine wash<br />Do not bleach</p>"
    assert html_to_text(html) == "Wash Care\nMachine wash\nDo not bleach"


def test_entities_are_decoded_and_whitespace_collapsed() -> None:
    assert html_to_text("<span>Tom   &amp;\n  Jerry</span>") == "Tom & Jerry"


def test_plain_and_empty_input() -> None:
    assert html_to_text("no markup") == "no markup"
    assert html_to_text("") == ""
    assert html_to_text("<br /><p> </p>") == ""
