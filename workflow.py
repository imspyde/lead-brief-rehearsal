import json
import os
import re
from dataclasses import dataclass
from html import unescape
from urllib.parse import urlparse
from urllib.request import Request, urlopen

from dagflows.authoring import Execution, Retry, Workflow
from dagflows.failure import EXECUTION, Fail
from dagflows.runtime import Ctx, Inputs

wf = Workflow("lead-brief")


@dataclass
class Leads:
    sites: list[str]


leads = wf.trigger("leads", event=Leads)


def read_site(site: str, wait: int) -> str:
    agent = {"User-Agent": "lead-brief"}
    req = Request(site, headers=agent)
    with urlopen(req, timeout=wait) as r:
        html = r.read(300_000).decode(errors="ignore")
    title = re.search(r"<title.*?>(.*?)</", html, re.S)
    about = title.group(1).strip() if title else site
    for tag in re.findall(r"<meta[^>]+>", html):
        if re.search(r'name="description"', tag, re.I):
            text = re.search(r'content="([^"]*)"', tag)
            if text:
                about += "\n" + text.group(1).strip()
            break
    return unescape(about)


def who_runs_email(site: str) -> str:
    domain = urlparse(site).hostname.removeprefix("www.")
    dns = "https://dns.google/resolve?type=MX&name="
    with urlopen(dns + domain, timeout=10) as r:
        answers = json.load(r).get("Answer", [])
    hosts = " ".join(a["data"] for a in answers).lower()
    if "google" in hosts:
        return "Google Workspace"
    if "outlook" in hosts:
        return "Microsoft 365"
    return hosts.split(" ")[-1].rstrip(".") or "no email"


def send_email(subject: str, text: str) -> None:
    body = {
        "from": "Lead brief <onboarding@resend.dev>",
        "to": os.environ["MY_EMAIL"],
        "subject": subject,
        "text": text,
    }
    key = os.environ["RESEND_API_KEY"]
    headers = {
        "Authorization": f"Bearer {key}",
        "Content-Type": "application/json",
        "User-Agent": "lead-brief",
    }
    url = "https://api.resend.com/emails"
    data = json.dumps(body).encode()
    urlopen(Request(url, data, headers), timeout=30).close()


@wf.node(
    depends=[leads],
    execution=Execution(machine="gp-2", timeout_secs=60),
    retry=Retry(max_attempts=3),
)
def websites(leads: Leads, ctx: Ctx) -> dict[str, str]:
    last_try = ctx.attempt == 2
    ctx.log.info(f"try {ctx.attempt + 1} of 3")
    about = {}
    for site in leads.sites:
        try:
            about[site] = read_site(site, 10)
        except OSError:
            if not last_try:
                raise Fail(
                    f"{site} didn't answer",
                    category=EXECUTION,
                    retry_after_ms=5_000,
                )
            ctx.log.info(f"{site} still didn't answer")
            about[site] = "Site didn't answer."
    return about


@wf.node(
    depends=[leads],
    execution=Execution(machine="gp-2"),
    retry=Retry(max_attempts=3),
)
def emails(leads: Leads) -> dict[str, str]:
    return {s: who_runs_email(s) for s in leads.sites}


@wf.node(
    depends=[websites, emails],
    env=["RESEND_API_KEY", "MY_EMAIL"],
    retry=Retry(max_attempts=1),
)
def brief(inputs: Inputs) -> dict:
    about = inputs["websites"].value()
    email = inputs["emails"].value()
    lines = [
        f"{site}\n{about[site]}\nEmail: {email[site]}"
        for site in about
    ]
    subject = f"Brief on {len(lines)} leads"
    send_email(subject, "\n\n".join(lines))
    return {"leads": len(lines)}
