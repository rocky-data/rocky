import { defineConfig } from "astro/config";
import starlight from "@astrojs/starlight";

export default defineConfig({
  site: "https://rocky-data.dev",
  redirects: {
    "/features/schema-drift/": "/concepts/schema-drift/",
    "/features/data-quality-checks/": "/concepts/data-quality-checks/",
    "/features/sql-generation/": "/concepts/sql-generation/",
    "/features/linters/": "/concepts/linters/",
    "/features/time-interval/": "/concepts/time-interval/",
    "/features/authentication/": "/reference/authentication/",
    "/features/permissions/": "/reference/permissions/",
    "/features/fivetran-state-cache/": "/reference/fivetran-state-cache/",
    "/features/comparison/": "/getting-started/introduction/",
    "/getting-started/comparison/": "/getting-started/introduction/",
    "/features/benchmarks/": "/getting-started/benchmarks/",
    "/features/all-features/": "/getting-started/introduction/",
    "/concepts/testing/": "/concepts/data-quality-checks/",
    "/concepts/adapters/": "/guides/adapter-sdk/",
    "/concepts/plan-store-v1-to-v2/": "/advanced/upgrade-notes/",
    "/dagster/schedules/": "/dagster/scheduling/",
    "/dagster/automation/": "/dagster/scheduling/",
    "/dagster/sensors/": "/dagster/scheduling/",
    "/dagster/translator/": "/dagster/assets/",
    "/concepts/ai-intent/": "/guides/ai-features/",
    "/guides/open-stack-acceptance/":
      "https://github.com/rocky-data/rocky/blob/main/examples/playground/pocs/05-orchestration/13-open-stack-acceptance/RUNBOOK.md",
  },
  integrations: [
    starlight({
      title: "Rocky",
      description: "A SQL transformation engine that checks your pipeline before it runs",
      logo: {
        dark: "./src/assets/rocky-logo-dark.svg",
        light: "./src/assets/rocky-logo-light.svg",
        alt: "Rocky",
        replacesTitle: true,
      },
      favicon: "/favicon.svg",
      social: [
        {
          icon: "github",
          label: "GitHub",
          href: "https://github.com/rocky-data/rocky",
        },
      ],
      editLink: {
        baseUrl: "https://github.com/rocky-data/rocky/edit/main/docs/",
      },
      // Groups follow what a reader is doing, not the folder a page sits in.
      // Add each new page here. `scripts/check-sidebar.mjs` fails the build
      // for a page that no group lists.
      sidebar: [
        {
          label: "Start here",
          items: [
            "getting-started/introduction",
            "getting-started/installation",
            "guides/playground",
            "getting-started/quickstart",
            "guides/connect-a-warehouse",
            "guides/browser-ui",
            "guides/ide-setup",
            "getting-started/examples",
          ],
        },
        {
          label: "Evaluate Rocky",
          items: [
            "getting-started/benchmarks",
            "getting-started/roadmap",
            "concepts/architecture-of-trust",
            "guides/no-lock-in",
          ],
        },
        {
          label: "Move from dbt",
          items: [
            "guides/migrate-from-dbt",
            "guides/using-dbt-packages",
            "guides/dbt-packages",
          ],
        },
        {
          label: "Build models",
          items: [
            "concepts/silver-layer",
            "concepts/rocky-dsl",
            "concepts/compiler",
            "concepts/dag-dependencies",
            "concepts/user-defined-functions",
            "concepts/linters",
            "concepts/data-quality-checks",
          ],
        },
        {
          label: "Load source data",
          items: [
            "concepts/bronze-layer",
            "concepts/schema-patterns",
            "guides/child-connectors",
            "guides/write-a-connector",
          ],
        },
        {
          label: "Run pipelines",
          items: [
            "concepts/execution-flow",
            "concepts/incremental",
            "concepts/time-interval",
            "concepts/content-addressed",
            "concepts/schema-drift",
            "concepts/state-management",
            "concepts/hooks",
            "guides/running-without-an-orchestrator",
            "guides/verify-a-run",
          ],
        },
        {
          label: "Change safely",
          items: [
            "guides/edit-one-model-loop",
            "guides/skip-and-defer",
            "concepts/shadow-mode",
            "guides/preview-a-pr",
            "guides/ci-cd",
          ],
        },
        {
          label: "Deploy and operate",
          items: [
            "guides/run-the-image",
            "guides/kubernetes",
            "guides/embedding",
            "advanced/deployment-contract",
            "guides/observability",
            "advanced/troubleshooting",
            "advanced/failure-modes",
            "advanced/per-table-error-containment",
            "advanced/upgrade-notes",
          ],
        },
        {
          label: "Govern",
          items: [
            "concepts/capability-matrix",
            "guides/governance",
            "concepts/model-governance",
            "concepts/cross-team-contracts",
            "concepts/downstream-consumers",
            "guides/testing-policies",
          ],
        },
        {
          label: "AI and agents",
          items: [
            "guides/ai-features",
            "concepts/operating-rocky-with-agents",
            "concepts/mcp-authoring",
          ],
        },
        {
          label: "Dagster",
          collapsed: true,
          items: [
            { autogenerate: { directory: "dagster" } },
          ],
        },
        {
          label: "Python SDK",
          collapsed: true,
          items: [
            { autogenerate: { directory: "python-sdk" } },
          ],
        },
        {
          label: "Reference",
          items: [
            "reference/cli",
            {
              label: "Commands",
              collapsed: true,
              items: [{ autogenerate: { directory: "reference/commands" } }],
            },
            "reference/configuration",
            "reference/model-format",
            "reference/node-selection",
            "reference/filters",
            "reference/json-output",
            "advanced/json-contract",
            {
              label: "Adapters",
              collapsed: true,
              items: [{ autogenerate: { directory: "reference/adapters" } }],
            },
            "reference/authentication",
            "reference/permissions",
            "reference/fivetran-state-cache",
            "guides/adapter-sdk",
            "reference/rocky-manifest-spec",
            "reference/glossary",
            "reference/changelog",
          ],
        },
        {
          label: "Internals and contributing",
          items: [
            "concepts/architecture",
            "concepts/sql-generation",
            "concepts/preview-internals",
            "advanced/contributing",
          ],
        },
      ],
    }),
  ],
});
