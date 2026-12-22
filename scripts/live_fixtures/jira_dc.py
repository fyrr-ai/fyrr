"""One Jira Data Center issue in a project whose viewer role includes a reader."""

from contextlib import contextmanager
from pathlib import Path

import requests

from ._atlassian import poll, server

JIRA = (
    "atlassian/jira-software:10.3.29@sha256:"
    "602a10d9602f992efbc743f2eda97d5e01d2f6e82d79d48af998e47e43557c11"
)


@contextmanager
def fixture(work: Path, marker: str):
    def request(method, address, token=None, **options):
        # A Jira session cookie would mix the accounts, so never keep one.
        with requests.Session() as session:
            session.trust_env = False
            if token:
                session.headers["Authorization"] = f"Bearer {token}"
            return session.request(method, address, timeout=60, allow_redirects=False, **options)

    database = {"ATL_DB_DRIVER": "org.postgresql.Driver", "ATL_DB_TYPE": "postgres72"}
    with (
        server(work, "Jira Software", JIRA, 8080, **database) as (url, password, key),
        requests.Session() as wizard,
    ):

        def ready(path, **options):
            poll(lambda: request("GET", url + path, **options).status_code == 200)

        # Jira reports FIRST_RUN before it serves the setup wizard.
        ready("/secure/SetupApplicationProperties!default.jspa")
        wizard.trust_env = False
        wizard.get(url, timeout=300).raise_for_status()

        def setup(step, following, **form):
            form["atl_token"] = wizard.cookies["atlassian.xsrf.token"]
            response = wizard.post(f"{url}/secure/{step}.jspa", data=form, timeout=300)
            response.raise_for_status()
            if following and f'action="{following}.jspa"' not in response.text:
                raise RuntimeError(f"Jira setup stopped at {step}")

        setup(
            "SetupApplicationProperties",
            "SetupLicense",
            title="Fyrr",
            mode="private",
            baseURL=url,
            nextStep="true",
        )
        setup("SetupLicense", "SetupAdminAccount", setupLicenseKey=key)
        setup(
            "SetupAdminAccount",
            "SetupMailNotifications",
            fullname="Admin",
            email="admin@example.invalid",
            username="admin",
            password=password,
            confirm=password,
        )
        setup("SetupMailNotifications", None, noemail="true")
        admin = ("admin", password)
        # Jira reports RUNNING before its REST plugins accept requests.
        ready("/rest/api/2/myself", auth=admin)

        def api(method, path, auth=admin, **data):
            response = request(method, url + path, auth=auth, json=data or None)
            response.raise_for_status()
            return response.json() if response.content else None

        def token(name):
            api(
                "POST",
                "/rest/api/2/user",
                name=name,
                password=password,
                displayName=name,
                emailAddress=f"{name}@example.invalid",
                applicationKeys=["jira-software"],
            )
            path = "/rest/pat/latest/tokens"
            return api("POST", path, (name, password), name="fixture", expirationDuration=1)[
                "rawToken"
            ]

        env = {"FYRR_JIRA_DC_TOKEN": token("indexer"), "FYRR_JIRA_DC_ALICE": token("alice")}
        role = api("POST", "/rest/api/2/role", name="Viewers", description="Test readers")["id"]
        # The default scheme lets every signed-in user browse the project.
        viewers = {"type": "projectRole", "parameter": str(role)}
        lead = {"type": "projectLead"}
        scheme = api(
            "POST",
            "/rest/api/2/permissionscheme",
            name="Private",
            permissions=[
                {"holder": viewers, "permission": "BROWSE_PROJECTS"},
                {"holder": lead, "permission": "BROWSE_PROJECTS"},
                {"holder": lead, "permission": "CREATE_ISSUES"},
                {"holder": lead, "permission": "ASSIGNABLE_USER"},
            ],
        )["id"]
        project = api(
            "POST",
            "/rest/api/2/project",
            key="HB",
            name="Handbook",
            projectTypeKey="business",
            projectTemplateKey="com.atlassian.jira-core-project-templates:jira-core-project-management",
            lead="admin",
            permissionScheme=scheme,
        )["id"]
        members = f"/rest/api/2/project/{project}/role/{role}"
        api("POST", members, user=["indexer"])
        kinds = api("GET", f"/rest/api/2/project/{project}")["issueTypes"]
        issue = api(
            "POST",
            "/rest/api/2/issue",
            fields={
                "project": {"id": str(project)},
                "issuetype": {"id": next(kind["id"] for kind in kinds if not kind["subtask"])},
                "summary": "Test",
                "description": marker,
            },
        )["id"]

        def read(variable):
            path = f"/rest/api/2/issue/{issue}?fields=updated,description"
            return request("GET", url + path, env[variable])

        original = read("FYRR_JIRA_DC_TOKEN").json()

        def check_access(allowed):
            if read("FYRR_JIRA_DC_TOKEN").json() != original:
                raise AssertionError("Indexed issue changed")
            response = read("FYRR_JIRA_DC_ALICE")
            # Jira answers a rejected token with 401.
            if response.status_code != (200 if allowed else 403) or (
                allowed and response.json() != original
            ):
                raise AssertionError("Unexpected Jira issue visibility")

        # An issue security level would also change its indexed revision.
        def revoke():
            api("DELETE", f"{members}?user=alice")
            check_access(False)

        def restore():
            api("POST", members, user=["alice"])
            check_access(True)

        restore()
        settings = {
            "api_endpoint": url,
            "api_token": {"env": "FYRR_JIRA_DC_TOKEN"},
            "profiles": [{"user_id": "alice", "api_token": {"env": "FYRR_JIRA_DC_ALICE"}}],
        }
        scope = {"project_id": int(project)}
        yield settings, scope, env, "usr:profile:live:alice", revoke, restore
