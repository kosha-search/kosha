# Kubernetes manifests

- `base/`: a Kosha stack (ingest, query and indexer pods) for one bucket and one Postgres
  database. Start here.
- `components/`: optional kustomize components: TLS between pods, a pinned query pool, private
  networking and GCS Workload Identity.

Make your own overlay on top of `base/` that sets the image tag, the `kosha-config` values
(bucket, prefix, region), the service account's cloud role and the `kosha-secret` Secret, then:

    kustomize build path/to/overlay | kubectl diff -f -
    kubectl apply -k path/to/overlay

Every setting is described in [docs/configuration.md](../docs/configuration.md). Read
[docs/high-availability.md](../docs/high-availability.md) before running more than one
ingest pod.
