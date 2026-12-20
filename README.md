_**`This project is in active development. A stable version will be released soon.`**_

# <img src="https://raw.githubusercontent.com/rmagen/unipop/master/docs/images/unipop-logo.png" width=70 style="vertical-align:middle;"> <span style="vertical-align:middle;">Unipop</span>

**Requires Java 21+** · Built on [Apache TinkerPop](http://tinkerpop.apache.org/) **3.8.3**

> Analyze data from **multiple sources** using the [power of
**graphs**](https://academy.datastax.com/resources/getting-started-graph-databases).

**Unipop** is a data [Federation](https://en.wikipedia.org/wiki/Federated_database_system)
and [Virtualization](https://en.wikipedia.org/wiki/Data_virtualization)
engine that models your data as a "virtual" graph,
exposing a querying API using the [Gremlin](http://tinkerpop.apache.org/gremlin.html) GQL
([Sql](https://github.com/twilmes/sql-gremlin)
and [SPARQL](https://github.com/dkuppitz/sparql-gremlin) are also available.)

This means you get the benefits of a graph data model without migrating/replicating/restructuring
your data, whether its stored in a ***RDBMS***, **_NoSql Store_**,
or any other data source (see "Customize and Extend" below.)


### Why Graphs?

Graphs provide a very "natural" way to analyze your data.
The simple Vertex/Edge structure makes it very easy to model complex and varied data,
and then analyze it by exploring the connections/relationships in it.

This is especially relevant for a data Federation / Virtualization platform,
which integrates a large variety of different data sources, structures, and schemas.


Our chosen GQL is **Gremlin**, which comes as part of the
[**Apache Tinkerpop**](http://tinkerpop.incubator.apache.org/) framework.
Let's compare Gremlin to _**SQL**_, the industry standard:

|           | Schema   | Relationships   | Flexibility   | Usability   |
|:---------:|----------|-----------------|---------------|-------------|
| SQL       | _Structured_ - Tables and their fields need to be explicitly defined. | Joins require knowledge of all relationships (PK/FK), and can become [quite complicated](http://sql2gremlin.com/#_recommendation). | Sql's syntax requires very specific, rigid structures. | Queries are loosely-typed "free text", often requiring complicated ORMs. |
| Gremlin   | _Unstructured_ - Different structures can be created on the fly. | Connections (i.e edges) are "First-class citizens", enabling easy exploration of your data. | Queries are written in a pipelined ("functional") syntax, providing considerable flexibility. | Host Language embedding. Easier to read, write, find errors, and reuse queries. |


The Tinkerpop framework also provides us with other useful features "out of the box":
- **Traversal Strategies** - an extensible query optimization mechanism.
Unipop utilizes this to implement different performance optimizations.
- **Console & Server** - production grade tooling.
- **Language Drivers** - JavaScript, TypeScript, PHP, Python, Java, Scala, .Net, Go.
- **Extensible Query Languages** - [Gremlin](http://tinkerpop.apache.org/gremlin.html),
[SQL](https://github.com/twilmes/sql-gremlin), [SPARQL](https://github.com/dkuppitz/sparql-gremlin)
- **DSL support**
- **Testing Framework**


## Modules

Unipop is a Maven multi-module project (Java 21, Apache TinkerPop 3.8.3):

| Module | Description |
|--------|-------------|
| `unipop-core` | Federation engine: the `UniGraph` implementation, query translation, and TinkerPop traversal strategies. |
| `unipop-jdbc` | JDBC / SQL source provider (verified against **PostgreSQL**). |
| `unipop-elastic` | Elasticsearch source provider (**Elasticsearch 9.x**, via the Elasticsearch Java API Client). |
| `unipop-rest` | HTTP / templated-REST source provider (built on the Elasticsearch provider). |
| `unipop-test` | Cross-backend integration tests. |

## Building & Testing

Requires **JDK 21+**. Maven is provided by the bundled wrapper (`./mvnw`, Maven 3.10); a
system Maven 3.9+ works too. All dependency and plugin versions live in the root `pom.xml`
(`<properties>` + `<dependencyManagement>`).

```bash
# Any JDK 21+ on PATH / JAVA_HOME. With mise, `mise install` uses the repo's mise.toml.
# (Homebrew: export JAVA_HOME=/opt/homebrew/opt/openjdk@21)

# Build all modules (skip tests for a fast build):
./mvnw clean install -DskipTests

# Run a module's test suite:
./mvnw -pl unipop-core test        # unit tests
./mvnw -pl unipop-jdbc test        # JDBC/PostgreSQL (no Docker)
./mvnw -pl unipop-elastic test     # Elasticsearch (Docker)
```

The test suites run against real backends, provisioned automatically:

- **JDBC** uses an embedded PostgreSQL (`io.zonky.test:embedded-postgres`, no Docker). The
  binaries BOM selects the right Postgres build for the host OS/arch (Linux, macOS, Windows).
- **Elasticsearch / REST / integration** use [Testcontainers](https://testcontainers.com/) and
  need a running Docker-compatible daemon. The socket is auto-detected (`DOCKER_HOST`,
  `/var/run/docker.sock`, Docker Desktop, `~/.testcontainers.properties`).
  - `-Dunipop.es.heap=512m` caps the Elasticsearch container's JVM heap (Testcontainers
    defaults to 2 GB — lower it on small VMs/CI runners).
  - `-Dunipop.es.image=docker.elastic.co/elasticsearch/elasticsearch:<9.x>` tests another server version.

TinkerPop process compliance is exercised via the shared Gherkin/Cucumber `.feature`
suites (`*FeatureTest`); structure compliance via the `*StructureSuite` classes. As a
partial federation provider, Unipop does not implement every TinkerPop capability, so
the suites run with `testFailureIgnore=true` and report a partial pass rate rather than
failing the build. See [`MIGRATION_NOTES.md`](MIGRATION_NOTES.md) for details.

## Getting started
*TBD*

#### Setup
- Console - a local instance with an interactive Shell for issuing queries.
- Server - a web server with WebSocket & HTTP APIs.
- Embedded - run Unipop inside any JVM based application.

#### Configure
Add your data sources to Unipop's configuration. Configuring a source entails mapping its schema to a "property
graph" model (i.e. vertices & edges).
Unipop is built in an extensible way, enabling many different mapping options.

#### Query
Console, Server, Embedded, or Language drivers

## Customize & Extend
*TBD*

## How it works
*TBD*

Technical details.

## Contributing
*TBD*
