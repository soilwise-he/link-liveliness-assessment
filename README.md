

# SoilWise-he Link Liveliness Assessment

The SoilWise-he project aims to develop an open access knowledge and data metadata catalogue to safeguard soils. This repository contains the Link Liveliness Assessment (LLA) component, which monitors and validates the links contained within metadata harvested for the SoilWise Repository (SWR).

## Features
- **Link validation** — Checks each link for availability and collects metadata such as file format, size, and last modification date
- **Broken link categorization** — Classifies broken links by error type: Redirection, Client, or Server errors
- **Deprecated link handling** — Marks links as deprecated after 10 consecutive failures
- **Polite crawling** — Links are grouped per site; each site is checked one link at a time, respecting its `robots.txt` crawl-delay (default 1s, max 10s). `429 Too Many Requests` pauses the site (Retry-After, max 60s) and is not counted as a failure
- **Lookup services** — DOI, Handle and w3id links are checked at the resolver (its 3xx answer) without following the redirect
- **OWS service support** — Detects OGC web services (WMS, WMTS, WFS, WCS, OGC API) and fetches their GetCapabilities every 30 days, or when a plain HEAD/GET fails, so working services are not reported as broken
- **On-demand validation** — Supports ad-hoc link checks that return instant results without writing to the database
- **Availability history** — Builds a status history for each URL when run periodically

## Installation

### Using Docker (recommended)

Run the api (set db connection details in environment)
```
docker run -p 8000:8000 ghcr.io/soilwise-he/link-liveliness-assessment
```

Run the task (set db connection details in environment)
```
docker run --rm --entrypoint python3 ghcr.io/soilwise-he/link-liveliness-assessment linkcheck/linkchecker.py
```

### Local setup
```bash
pip install -r requirements.txt
```
Then set up your `.env` file and ensure PostgreSQL is running and accessible.


### Configuration (`.env`)

| Variable | Default | Description |
|---|---|---|
| `POSTGRES_HOST`, `POSTGRES_PORT`, `POSTGRES_DB`, `POSTGRES_USER`, `POSTGRES_PASSWORD` | — | Database connection (required) |
| `POSTGRES_SCHEMA` | `public` | Schema for the LLA tables |
| `STOREINDB` | `true` | Save results to the database |
| `FULL_REFRESH` | `false` | `true` empties `links` and `validation_history` before the run. Use for a single run, then set back to `false` |
| `LL_LIMIT` | — (all) | Max rows the link checker reads from `metadata.distributions`, e.g. `20` for a quick test |
| `ROOTPATH` | `/` | URL prefix the API is published under, e.g. `/lla` if the proxy serves it at `https://example.org/lla` |

Data is kept between runs, so each run builds on the previous one. Existing databases created by an older version need:
```sql
ALTER TABLE links ADD COLUMN caps_last_checked TIMESTAMP;
```

Run the api locally.

```
python3 -m uvicorn api:app --reload --host 0.0.0.0 --port 8000
```

### Kubernetes

The manifests in [`k8s/`](k8s/) run LLA as two parts that share one image:

| File | What it does |
|---|---|
| `namespace.yaml` | Namespace `soilwise-test` |
| `configmap.yaml` | All settings except the DB user and password, see [Configuration](#configuration-env) (`lla-config`) |
| `secret.example.yaml` | Template for the DB user and password (`lla-db-credentials`) |
| `deployment.yaml` | The API, always running on port 8000 |
| `service.yaml` | Address for the API inside the cluster: `lla-api-svc:8000` |
| `cronjob.yaml` | The link checker, every Sunday 02:00 |

The link checker writes its results to the database and the API reads them from there. One DB user is used for both. It needs read access on `metadata.distributions`, and read/write access on the LLA schema (`linky`). The schema must already exist. The tables are created on the first run.

#### 1. Build the image as a tarball

The cluster gets the image from a `.tar` file instead of pulling it from a registry. Use the same image name and tag as in `deployment.yaml` and `cronjob.yaml`, and give each new version a new tag.

```
docker build -t ghcr.io/soilwise-he/link-liveliness-assessment:<version> .
docker save ghcr.io/soilwise-he/link-liveliness-assessment:<version> -o lla-<version>.tar
```

If you build on an ARM machine (e.g. Apple Silicon), add `--platform linux/amd64` to the build command.

#### 2. Import the tarball on the cluster nodes

```
sudo k3s ctr images import lla-<version>.tar        # k3s
sudo ctr -n k8s.io images import lla-<version>.tar  # plain containerd
```

`imagePullPolicy: IfNotPresent` makes the pods use this local image.

#### 3. Apply the manifests

Copy `secret.example.yaml` to `secret.yaml` and fill in the user and password. `secret.yaml` is ignored by git, so don't commit it. Then apply the files in this order:

```
kubectl apply -f k8s/namespace.yaml
kubectl apply -f k8s/secret.yaml
kubectl apply -f k8s/configmap.yaml
kubectl apply -f k8s/deployment.yaml
kubectl apply -f k8s/service.yaml
kubectl apply -f k8s/cronjob.yaml
```

#### 4. Run the link checker once (first deployment only)

Applying the manifests starts the API right away, but the CronJob's first run is only the next Sunday at 02:00. Until then the link tables are empty. On the very first deployment, run the checker once by hand:

```
kubectl create job --from=cronjob/lla-linkchecker lla-first-run -n soilwise-test
kubectl logs -f job/lla-first-run -n soilwise-test
```

This runs the same image, command and settings as the CronJob, one time. The weekly schedule is not affected.

To run the checker by hand again later, use a new job name, or delete the old job first (`kubectl delete job lla-first-run -n soilwise-test`). Kubernetes keeps the last 3 successful and 3 failed checker runs, so their logs can be read after they finish.

#### 5. Verify the installation

```
kubectl get pods,svc,cronjob -n soilwise-test
kubectl port-forward svc/lla-api-svc 8000:8000 -n soilwise-test
```

Expected: the `lla-api` pod is `Running`, and the `lla-first-run` pod is `Completed`.

With the port-forward open:

| URL | Expected output |
|---|---|
| http://localhost:8000/docs | HTTP 200, the Swagger page listing the endpoints in [Usage](#usage) |
| http://localhost:8000/Links_per_site?limit=5 | After the first run: a JSON list like `[{"host": "example.org", "total_links": 120, "deprecated_links": 0}, ...]`. Before it: `[]` |

#### Contact

<name>, <email>

## Usage

The LLA component runs automatically as a **weekly CI/CD pipeline**. It can also be triggered manually or used via its FastAPI endpoints.

### Available endpoints

**Check a specific URL on-demand** (no database storage):
```bash
curl -X POST http://<host>:<port>:/check-url \
  -H "Content-Type: application/json" \
  -d '{"url": "https://example.com/dataset", "check_ogc_capabilities": false}'
```
Returns status code, content type, file size, redirect info, and a diagnostic message. Private/internal addresses (localhost, `10.x`, `192.168.x`, ...) are refused.

**Query broken links by error type:**
```bash
curl http://<host>:<port>:/Redirection_URLs/3xx
curl http://<host>:<port>:/Client_Error_URLs/4xx
curl http://<host>:<port>:/Server_Errors_URLs/5xx
curl http://<host>:<port>:/Timeout_URLs
```
4xx and 5xx only list links that are currently failing.

**Number of links per site** (total and deprecated, largest first):
```bash
curl "http://<host>:<port>:/Links_per_site?limit=100"
```

**Check the status of a specific URL:**
```bash
curl http://<host>:<port>:/status/https://example.com
```

**View the full validation history of a URL:**
```bash
curl "http://<host>:<port>:/URL_status_history?url=https://example.com/dataset&limit=100"
```

**List all deprecated URLs:**
```bash
curl http://<host>:<port>:/Deprecated_URLs
```

The response includes status code, content metadata, redirect information, and diagnostic messages.
### API fields

| Field | Description |
|---|---|
| `link_type` | File format of the resource (e.g., `image/jpeg`, `application/pdf`) |
| `link_size` | Size of the resource in bytes |
| `last_modified` | Timestamp of the resource's last modification |
| `gis_capabilities` | GetCapabilities summary for OGC services (layers, bbox, CRS, ...) |
| `caps_last_checked` | When `gis_capabilities` was last fetched successfully |

### Main Component Diagram
```mermaid
flowchart LR
    H["Harvester"]-- "writes" -->MR[("Record Table")]
    MR-- "reads" -->LAA["Link Liveliness Assessment"]
    MR-- "reads" -->CA["Catalogue"]
    LAA-- "writes" -->LLAL[("Links Table")]
    LAA-- "writes" -->LLAVH[("Validation History Table")]
    CA-- "reads" -->API["API"]
    LLAL-- "writes" -->API
    LLAVH-- "writes" -->API
```

### Database design
```mermaid
classDiagram
    Links <|-- Validation_history
    Links <|-- Records
    Links : +Int ID
    Links : +Int fk_records
    Links : +String Urlname
    Links : +String deprecated
    Links : +String link_type
    Links : +Int link_size
    Links : +DateTime last_modified
    Links : +String Consecutive_failures
    Links : +JSONB gis_capabilities
    Links : +DateTime caps_last_checked
    class Records{
    +Int ID
    +String Records
    }
    class Validation_history{
      +Int ID
      +Int fk_link
      +String Statuscode
     +String isRedirect
     +String Errormessage
     +Date Timestamp
    }
```

## Additional Information

### Architecture

The LLA component is built with the following stack:

| Technology | Role |
|---|---|
| Python | Linkchecker integration, API development, database interactions |
| PostgreSQL | Primary database for links and validation history |
| FastAPI | REST API with auto-generated Swagger documentation |
| Docker | Containerized deployment |
| CI/CD | Automated weekly pipeline runs |

### Database Design

**Links table** — stores URL metadata per record: `ID`, `fk_records`, `Urlname`, `deprecated`, `link_type`, `link_size`, `last_modified`, `Consecutive_failures`, `gis_capabilities`, `caps_last_checked`

**Validation_history table** — stores per-check results: `ID`, `fk_link`, `Statuscode`, `isRedirect`, `Errormessage`, `Timestamp`

**Records table** — source metadata records: `ID`, `Records`

### Key Design Decisions

- Only links in the `ogc-api:records` links section are tested (not links embedded in abstracts) to avoid redundant checks across pages.
- OGC services are handled with a dedicated script that appends required parameters before validation.
- DOI, Handle and w3id links are validated at the resolver only; a 3xx answer means the identifier is registered.
- Links that fail repeatedly are marked as deprecated and no longer added to the validation history.
- Each link is associated with the record(s) that reference it, enabling targeted notifications when a broken link is found.
- A front-end widget displays the status of each link giving users directl feedback on resource availability.

---

## SoilWise-he Project

This work has been initiated as part of the [SoilWise-he](https://soilwise-he.eu) project. The project receives funding from the European Union's HORIZON Innovation Actions 2022 under grant agreement No. 101112838. Views and opinions expressed are however those of the author(s) only and do not necessarily reflect those of the European Union or Research Executive Agency. Neither the European Union nor the granting authority can be held responsible for them.
