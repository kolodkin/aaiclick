Example Projects
---

End-to-end orchestration projects on real-world data. Each lives in
`example_projects/<name>/` with one shell script as its entry point, which runs
in exactly one [deployment mode](deployment.md#deployment-modes):

| Project            | Mode        |
|--------------------|-------------|
| Basic Worker       | Distributed |
| chdb Benchmark     | Local       |
| Cyber Threat Feeds | Local       |
| EuroSAT Land-Cover | Distributed |
| EuroSAT Scenes     | Kubernetes  |
| Movie Plot RAG     | Local       |
| Numba Mandelbrot   | Distributed |
| NYC Taxi Pipeline  | Distributed |

Local scripts ignore any server URLs in the environment and take job kwargs as
`--params '<JSON>'`; distributed scripts apply migrations, start a background
and an execution worker, and take job kwargs as `--set KEY=VALUE`. The Kubernetes script installs the
released Helm chart on a local k3d cluster and takes `--set KEY=VALUE` too.

=== "Basic Worker"

    --8<-- "example_projects/basic_worker/README.md"

=== "chdb Benchmark"

    --8<-- "example_projects/chdb_benchmark/README.md"

=== "Cyber Threat Feeds"

    --8<-- "example_projects/cyber_threat_feeds/README.md"

=== "EuroSAT Land-Cover"

    --8<-- "example_projects/eurosat_landcover/README.md"

=== "EuroSAT Scenes"

    --8<-- "example_projects/eurosat_scenes/README.md"

=== "Movie Plot RAG"

    --8<-- "example_projects/movie_plot_rag/README.md"

=== "Numba Mandelbrot"

    --8<-- "example_projects/numba_mandelbrot/README.md"

=== "NYC Taxi Pipeline"

    --8<-- "example_projects/nyc_taxi_pipeline/README.md"
