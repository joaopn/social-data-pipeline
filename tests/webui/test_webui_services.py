"""The Services page (`/services`): the one button of each row, the addresses it replaced, and the fields its side panels post."""

from __future__ import annotations

import re

import pytest

pytest.importorskip("fastapi")
pytest.importorskip("starlette.testclient")

from webui_helpers import a_worker, db_status, log_in, worker_list


@pytest.fixture
def client(make_app, make_client):
    made = make_client(make_app())
    assert log_in(made).status_code == 303
    return made


def rows_of(page):
    """The rows of the page's tables by the service's name."""
    return {re.search(r'class="nm[^"]*">([^<]*)<', row)[1]: row for row in re.findall(r"<tr>(.*?)</tr>", page, re.S) if 'class="nm' in row}


def buttons(row):
    """The labels of a row's buttons and links outside its menu."""
    return re.findall(r"<(?:a|button)[^>]*>([^<]*)</", re.sub(r"<details.*?</details>", "", row.split('class="act"')[1], flags=re.S))


def test_each_row_offers_the_one_button_that_applies_to_its_state(client, broker):
    """Bug class: Start offered on a running service or Stop on a stopped one (a click that does nothing, or stops what was meant to start), or an action on a database that is not set up."""
    broker.answers["db.status"] = db_status(mcp=[{"db": "postgres", "port": 8000, "running": True, "read_only": True}, {"db": "mongo", "port": 3000, "running": False, "read_only": True}])
    page = client.get("/services").text
    rows = rows_of(page)
    assert {name: buttons(row) for name, row in rows.items()} == {
        "StarRocks": ["Set up…"], "MongoDB": ["Start"], "PostgreSQL": ["Stop"], "postgres-mcp": ["Stop"], "mongo-mcp": ["Start"], "Query scheduler": ["Set up…"],
    }
    assert "<details" not in rows["StarRocks"] and 'href="/databases/setup?new=1&amp;db=starrocks"' in rows["StarRocks"]
    # A Start opens a panel that is there.
    opened = re.findall(r'data-open="([^"]+)"', page)
    assert {"panel-start-mongo", "panel-start-mongo-mcp", "panel-start-every"} <= set(opened) and all(f'<aside class="drawer" id="{panel}"' in page for panel in opened)


def test_the_old_addresses_lead_to_the_services_page(client):
    """Bug class: a bookmark or a link of another page to the Databases or Workers page that ends nowhere, or an old entry left in the column."""
    for path in ("/databases", "/databases/postgres", "/databases/starrocks", "/workers"):
        assert [(client.get(path + query).status_code, client.get(path + query).headers["location"]) for query in ("", "?fresh=1", "?tab=mcp")] == [(303, "/services"), (303, "/services?fresh=1"), (303, "/services")], path
    column = re.search(r'<nav class="side".*?</nav>', client.get("/services").text, re.S)[0]
    assert re.findall(r'href="(/services|/databases|/workers)"[^>]*>([^<]*)<', column) == [("/services", "Services")]


def test_the_side_panels_post_the_fields_they_posted_before(client, broker):
    """Bug class: a form moved into a panel that lost or renamed a field (the broker then refuses it, or a start runs without its password)."""
    broker.answers["worker.list"] = worker_list(a_worker())
    forms = [re.findall(r'<(?:input|select)[^>]* name="([^"]+)"(?: value="([^"]*)")?', form) for form in re.findall(r'<form method="post" action="/pending"[^>]*>(.*?)</form>', client.get("/services").text, re.S)]
    fields = {}
    for form in forms:
        fields.setdefault(dict(form)["action"], []).append([(name, value) for name, value in form if name not in ("form_token", "action")])
    assert fields["worker.add"] == [[("name", ""), ("shared_folder", ""), ("gpus", ""), ("gpu_shared_folder", "")]]
    assert fields["session.set_db_password"] == [[("password", "")]] and fields["session.clear_db_password"] == [[]]
    assert fields["db.start"] == [[("service", ""), ("admin_password", "")], [("service", "mongo"), ("admin_password", "")]]
    assert fields["db.stop"] == [[("service", "")], [("service", "postgres")]] and fields["worker.remove"] == [[("name", "gpu-01")]]
