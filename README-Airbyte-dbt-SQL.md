# Engenharia de Dados com Airbyte, dbt e SQL

Material de revisão da disciplina da Data Science Academy. O conteúdo segue os temas da ementa; explicações e exemplos técnicos são complementos didáticos, não transcrições das aulas ou soluções oficiais dos laboratórios.

## Sumário

1. [Fundamentos de ETL e ELT](#1-fundamentos-de-etl-e-elt)
2. [Ciclo de vida e qualidade](#2-ciclo-de-vida-e-qualidade)
3. [Airbyte e Docker](#3-airbyte-e-docker)
4. [CDC](#4-cdc)
5. [Sincronização incremental](#5-sincronização-incremental)
6. [SQL avançado](#6-sql-avançado)
7. [Analytics Engineering e LLMs](#7-analytics-engineering-e-llms)
8. [Fundamentos do dbt](#8-fundamentos-do-dbt)
9. [Modelagem e materializações](#9-modelagem-e-materializações)
10. [Macros, snapshots e refatoramento](#10-macros-snapshots-e-refatoramento)
11. [Testes e confiabilidade](#11-testes-e-confiabilidade)
12. [DataOps, linhagem e automação](#12-dataops-linhagem-e-automação)
13. [BigQuery, Snowflake e integração](#13-bigquery-snowflake-e-integração)
14. [Laboratórios](#14-laboratórios)
15. [Checklist de revisão](#15-checklist-de-revisão)
16. [Referências](#16-referências)

## 1. Fundamentos de ETL e ELT

A Engenharia de Dados desenvolve e mantém sistemas para coletar, integrar, transformar e disponibilizar dados confiáveis, escaláveis e acessíveis para aplicações analíticas e operacionais.

- **Extract:** coleta dados de bancos, APIs, arquivos e outras fontes.
- **Transform:** aplica limpeza, padronização, integração, regras de negócio e agregações.
- **Load:** persiste os dados no destino, por exemplo um Data Warehouse.

```mermaid
flowchart LR
    A[Fontes] --> B[Extração] --> C[Transformação] --> D[Destino]
    E[Fontes] --> F[Extração] --> G[Destino] --> H[Transformação no destino]
```

| Critério | ETL | ELT |
|---|---|---|
| Ordem | Extrair, transformar, carregar | Extrair, carregar, transformar |
| Computação | Antes da carga | No ambiente de destino |
| Dados brutos no destino | Não necessariamente | Frequentemente preservados |
| Aplicação | Integrações com transformação prévia | Plataformas analíticas escaláveis |
| Ferramentas exemplificativas | Spark, Pentaho | Airbyte + dbt |

### Modern Data Stack

Conjunto modular de ferramentas que separa responsabilidades de ingestão, armazenamento, transformação, orquestração, governança e consumo. ELT é uma abordagem comum, mas não obrigatória.

```mermaid
flowchart LR
    A[APIs e bancos] --> B[Airbyte]
    B --> C[Data Warehouse - Raw]
    C --> D[dbt e SQL]
    D --> E[Data Marts]
    E --> F[BI e Analytics]
    G[Orquestração e monitoramento] -.-> B
    G -.-> D
```

## 2. Ciclo de vida e qualidade

Uma sequência de referência para projetos ETL/ELT:

1. Levantar requisitos e SLAs de atualização.
2. Identificar fontes, contratos e responsáveis.
3. Realizar profiling e avaliar volume, tipos e qualidade.
4. Definir arquitetura, destino e estratégia de carga.
5. Implementar extração e transformação.
6. Validar regras, integridade e reconciliação.
7. Versionar e revisar alterações.
8. Implantar em ambiente controlado.
9. Monitorar execução, custos e qualidade.
10. Evoluir e manter o pipeline.

### Tratamento de dados

| Problema | Estratégias | Cuidados |
|---|---|---|
| Valores ausentes | Imputação, exclusão, sinalização | Não confundir ausência com zero |
| Duplicatas | Chaves de negócio, deduplicação | Definir granularidade e critério de desempate |
| Tipos inconsistentes | Cast e padronização | Tratar conversões inválidas |
| Valores fora do domínio | Validação e quarentena | Outliers podem ser legítimos |
| Mudança de esquema | Contratos e evolução controlada | Evitar quebra de consumidores |

Dimensões de qualidade: completude, unicidade, validade, consistência, atualidade e acurácia. Acurácia exige referência confiável; passar em testes estruturais não garante que um valor seja verdadeiro.

**Idempotência:** reexecutar um processamento com as mesmas entradas não deve gerar duplicações ou efeitos indevidos. Use chaves estáveis, operações de merge e checkpoints consistentes.

**Versionamento:** armazenar SQL, configurações e testes em Git; usar branches, revisão de código e CI. Não versionar credenciais.

## 3. Airbyte e Docker

Airbyte é uma plataforma de integração e replicação de dados baseada em conectores. Seu papel típico em ELT é extrair e carregar dados; transformações analíticas podem ser realizadas posteriormente pelo dbt.

| Componente | Responsabilidade |
|---|---|
| Source | Conectar e ler dados da origem |
| Destination | Gravar dados no destino |
| Connection | Definir origem, destino, streams e sincronização |
| Stream | Conjunto lógico de registros, como tabela ou entidade |
| Connector | Implementar protocolo de leitura ou escrita |
| Job | Representar uma execução de sincronização |
| State | Registrar progresso para retomada incremental |

### Cloud vs. Local

| Aspecto | Airbyte Cloud | Airbyte autogerenciado |
|---|---|---|
| Infraestrutura | Gerenciada pelo fornecedor | Responsabilidade da equipe |
| Operação | Menor esforço operacional | Maior controle e manutenção |
| Rede | Exige conectividade apropriada | Pode operar em rede privada |
| Custos | Plano e consumo | Infraestrutura e operação |

Docker empacota aplicações e dependências em imagens. Containers são instâncias dessas imagens; volumes persistem dados e redes permitem comunicação entre serviços.

```bash
docker ps -a
docker images
docker logs <container>
docker inspect <container>
docker network ls
docker volume ls
```

A instalação do Airbyte varia por versão. Consultar a documentação correspondente; não presumir que comandos antigos de Docker Compose funcionem em versões recentes.

### Fluxo de configuração

1. Preparar bancos de origem e destino e permissões mínimas.
2. Criar Source e Destination e testar conectividade.
3. Criar Connection, selecionar streams e modos de sincronização.
4. Executar sincronização e consultar Job History.
5. Validar dados, metadados e contagens no destino.

Troubleshooting: verificar DNS, portas, autenticação, TLS, permissões, compatibilidade do conector, recursos computacionais e logs. Dentro de um container, `localhost` normalmente aponta para o próprio container, não para o host.

## 4. CDC

**Change Data Capture (CDC)** captura alterações de dados na origem, incluindo inserções, atualizações e exclusões quando suportadas pelo conector e pela configuração.

```mermaid
flowchart LR
    A[Transações PostgreSQL] --> B[WAL]
    B --> C[Logical Decoding]
    C --> D[Conector CDC]
    D --> E[Destino]
```

- **WAL (Write-Ahead Log):** registro de alterações usado para durabilidade e recuperação do PostgreSQL.
- **Logical Decoding:** converte registros do WAL em mudanças lógicas consumíveis.
- **Publication:** define tabelas e operações publicadas para replicação lógica.
- **Replication slot:** mantém a posição de consumo e pode reter WAL ainda necessário.
- **Snapshot inicial:** estabelece a base antes da captura contínua de mudanças, conforme o conector.

Exemplo ilustrativo de publicação PostgreSQL (não é configuração completa do Airbyte):

```sql
CREATE PUBLICATION airbyte_pub FOR TABLE public.orders;
```

Pré-requisitos incluem configuração de replicação lógica, permissões, slots e conectividade adequados. Monitorar lag e retenção de WAL: um consumidor parado pode provocar crescimento de disco.

CDC reduz leituras repetidas da tabela e pode capturar exclusões físicas. Não garante latência instantânea nem processamento exatamente uma vez em todo o pipeline.

## 5. Sincronização incremental

A sincronização incremental transfere apenas registros novos ou alterados desde uma posição conhecida. O **cursor** é um campo ou posição usado para determinar o progresso, por exemplo `updated_at`. A **chave primária** identifica registros para deduplicação ou atualização; não tem necessariamente a mesma função do cursor.

| Modo conceitual | Comportamento | Aplicação |
|---|---|---|
| Full refresh overwrite | Substitui o conteúdo | Tabelas pequenas ou snapshots |
| Full refresh append | Acrescenta uma nova cópia | Histórico de extrações |
| Incremental append | Acrescenta mudanças | Eventos e histórico |
| Incremental deduplicated | Mantém versão consolidada por chave | Estado atual de entidades |
| CDC | Captura alterações pelo log | Replicação de bancos transacionais |

Os nomes e modos disponíveis dependem da versão e do conector Airbyte. CDC é uma técnica de captura, não necessariamente um modo de escrita exclusivo.

```sql
SELECT * FROM orders
WHERE updated_at >= :watermark;
```

Exemplo conceitual: o limite inclusivo permite reler registros na fronteira; a escrita deve deduplicá-los. Empates de timestamp, alterações atrasadas, relógios inconsistentes e exclusões físicas exigem tratamento específico. Persistir o watermark apenas após confirmação da carga.

| Cursor por coluna | CDC por log |
|---|---|
| Consulta registros por valor de cursor | Consome alterações registradas |
| Depende de atualização correta do campo | Depende de configuração e retenção do log |
| Geralmente não detecta exclusão física | Pode detectar exclusões |
| Mais simples em algumas fontes | Maior complexidade operacional |

## 6. SQL avançado

SQL permite transformar, integrar, agregar e validar dados diretamente em bancos e plataformas analíticas.

### CTEs e subconsultas

CTEs (`WITH`) nomeiam etapas de uma consulta, facilitando leitura e manutenção. Não garantem materialização ou ganho de performance.

```sql
WITH sales AS (
    SELECT customer_id, SUM(amount) AS total
    FROM orders
    GROUP BY customer_id
)
SELECT * FROM sales WHERE total > 1000;
```

### Funções de janela

Calculam resultados sobre grupos de linhas sem necessariamente reduzir a granularidade.

| Função | Aplicação |
|---|---|
| ROW_NUMBER | Numeração e deduplicação |
| RANK / DENSE_RANK | Classificação com empates |
| LAG / LEAD | Comparação temporal |
| SUM OVER | Acumulados |
| AVG OVER | Médias móveis |

```sql
WITH ranked AS (
    SELECT *, ROW_NUMBER() OVER (
        PARTITION BY order_id ORDER BY updated_at DESC, ingestion_id DESC
    ) AS rn
    FROM raw_orders
)
SELECT * FROM ranked WHERE rn = 1;
```

### Joins e merge

| Operação | Resultado |
|---|---|
| INNER JOIN | Correspondências em ambas as tabelas |
| LEFT JOIN | Todas as linhas da esquerda e correspondências |
| FULL OUTER JOIN | Linhas de ambos os lados, inclusive sem correspondência |
| CROSS JOIN | Produto cartesiano |
| MERGE | Inserção/atualização e outras ações condicionais, conforme dialeto |

```sql
MERGE INTO target_orders AS t
USING staged_orders AS s ON t.order_id = s.order_id
WHEN MATCHED THEN UPDATE SET amount = s.amount
WHEN NOT MATCHED THEN INSERT (order_id, amount)
VALUES (s.order_id, s.amount);
```

A origem do merge deve ter granularidade compatível com a chave de destino. Sintaxe e suporte variam entre bancos.

### Otimização e plano de execução

```sql
-- PostgreSQL: executa a consulta e coleta métricas reais
EXPLAIN (ANALYZE, BUFFERS)
SELECT * FROM orders WHERE customer_id = 42;

CREATE INDEX idx_orders_customer ON orders(customer_id);
```

Avaliar estimativas versus linhas reais, scans, joins, sorts, uso de memória e I/O. Índices podem acelerar filtros seletivos, mas aumentam custo de escrita e armazenamento. Em warehouses colunares, particionamento, clustering e redução de bytes lidos podem ser mais relevantes que índices tradicionais.

Boas práticas: selecionar apenas colunas necessárias, filtrar cedo quando semanticamente correto, evitar joins com multiplicação inesperada, parametrizar consultas e usar menor privilégio. `EXPLAIN ANALYZE` executa a instrução: cuidado com operações de escrita.

## 7. Analytics Engineering e LLMs

Analytics Engineering transforma dados brutos em modelos analíticos confiáveis, documentados e reutilizáveis. Aproxima práticas de engenharia de software da modelagem de dados e das necessidades de negócio.

| Papel | Foco típico |
|---|---|
| Data Engineer | Ingestão, infraestrutura e pipelines |
| Analytics Engineer | Transformações, modelos, testes e métricas |
| Data Analyst | Análises, visualizações e decisões |

As responsabilidades podem se sobrepor.

### Python, SQL e LLMs

LLMs são modelos de linguagem capazes de gerar texto a partir de contexto e instruções. Podem apoiar a interpretação de resultados SQL, mas não substituem validação dos cálculos.

```mermaid
flowchart LR
    A[Banco de dados] --> B[Consulta SQL]
    B --> C[Python - resultados agregados]
    C --> D[Prompt e LLM]
    D --> E[Insights para revisão]
```

Prompt Engineering: definir objetivo, contexto, restrições, formato esperado e critérios de resposta. Exemplo: "Resuma os indicadores fornecidos, cite os valores usados e não invente causas para variações".

Usar dados agregados ou autorizados, proteger informações sensíveis, limitar permissões, validar respostas e controlar custos. Um LLM pode produzir afirmações incorretas mesmo com contexto adequado.

## 8. Fundamentos do dbt

**dbt (Data Build Tool)** organiza transformações analíticas como código, executando modelos no ambiente de dados por meio de adaptadores. Não é, por padrão, uma ferramenta de extração e replicação como o Airbyte.

| Componente | Finalidade |
|---|---|
| Model | Consulta que define uma transformação |
| Source | Declaração de tabela externa ao projeto |
| ref() | Referência a modelo e dependência no DAG |
| source() | Referência a uma fonte declarada |
| Macro | Lógica reutilizável com Jinja |
| Seed | Dados CSV versionados e carregáveis |
| Snapshot | Histórico de alterações de registros |
| Test | Verificação automatizada |
| Semantic Layer | Definição centralizada de métricas e semântica, conforme suporte |

### dbt Core vs. dbt Cloud

Core é executado via CLI, com infraestrutura e automação administradas pela equipe. Cloud oferece ambiente gerenciado e recursos de desenvolvimento, execução e monitoramento conforme plano. Adaptadores conectam o dbt a plataformas como PostgreSQL, BigQuery e Snowflake.

```bash
# Exemplo com adaptador PostgreSQL
pip install dbt-postgres
dbt init projeto_dados
cd projeto_dados
dbt debug
dbt run
dbt test
dbt docs generate
dbt docs serve
```

### Estrutura de projeto

```text
projeto_dados/
├── dbt_project.yml
├── models/
│   ├── staging/
│   ├── intermediate/
│   └── marts/
├── macros/
├── snapshots/
├── seeds/
└── tests/
```

`profiles.yml` configura conexão e targets no dbt Core. `dbt_project.yml` configura o projeto e padrões de modelos. Exemplo de profile PostgreSQL:

```yaml
projeto_dados:
  target: dev
  outputs:
    dev:
      type: postgres
      host: localhost
      port: 5432
      user: "{{ env_var('DB_USER') }}"
      password: "{{ env_var('DB_PASSWORD') }}"
      dbname: analytics
      schema: dev
      threads: 4
```

O campo `profile` do projeto deve corresponder ao nome do profile. Não incluir senhas no Git.

## 9. Modelagem e materializações

- **Staging:** padronização de nomes, tipos e limpeza inicial.
- **Intermediate:** integração e regras reutilizáveis.
- **Marts:** modelos orientados a entidades, processos e consumo analítico.

```mermaid
flowchart LR
    A[Raw orders] --> B[stg_orders]
    C[Raw customers] --> D[stg_customers]
    B --> E[int_customer_orders]
    D --> E
    E --> F[mart_customer_sales]
```

```yaml
# models/staging/sources.yml
version: 2
sources:
  - name: raw
    schema: raw
    tables:
      - name: orders
```

```sql
-- models/staging/stg_orders.sql
select order_id, customer_id,
       cast(amount as numeric) as amount,
       updated_at
from {{ source('raw', 'orders') }}
```

```sql
-- models/marts/mart_customer_sales.sql
{{ config(materialized='table') }}
select customer_id, sum(amount) as total_sales
from {{ ref('stg_orders') }}
group by customer_id
```

| Materialização | Característica | Trade-off |
|---|---|---|
| view | Consulta persistida como definição | Reprocessamento na leitura |
| table | Resultado persistido | Reconstrução e armazenamento |
| incremental | Processa subconjunto de dados | Maior complexidade de atualização |
| ephemeral | SQL incorporado aos dependentes | Pode gerar consultas extensas |

### Modelo incremental

```sql
{{ config(materialized='incremental', unique_key='order_id', incremental_strategy='merge') }}
select order_id, customer_id, amount, updated_at
from {{ ref('stg_orders') }}
{% if is_incremental() %}
where updated_at >= (select coalesce(max(updated_at), cast('1900-01-01' as timestamp)) from {{ this }})
{% endif %}
```

Exemplo requer adaptador com suporte a merge e fonte deduplicada. Dados atrasados podem exigir janela de reprocessamento; exclusões precisam de estratégia explícita. `unique_key` não substitui um teste de unicidade.

```bash
dbt run --select mart_customer_sales
dbt build --select +mart_customer_sales
dbt run --full-refresh --select modelo_incremental
```

`--full-refresh` pode reconstruir modelos incrementais e aumentar custo. Avaliar impacto antes de executar em produção.

## 10. Macros, snapshots e refatoramento

Macros encapsulam SQL reutilizável com Jinja, reduzindo repetição e centralizando regras.

```sql
-- macros/normalize_text.sql
{% macro normalize_text(column_name) %}
    upper(trim({{ column_name }}))
{% endmacro %}
```

```sql
select {{ normalize_text('customer_name') }} as customer_name
from {{ source('raw', 'customers') }}
```

Refatoramento melhora estrutura e manutenção sem alterar o comportamento esperado. Validar equivalência com testes e reconciliação antes do deploy.

### Snapshots

Snapshots preservam versões históricas de registros mutáveis, de forma semelhante a SCD Type 2. A estratégia timestamp utiliza um campo confiável de atualização; a estratégia check compara colunas. O histórico reflete alterações observadas nas execuções, não necessariamente todas as mudanças intermediárias.

```sql
{% snapshot customers_snapshot %}
{{ config(target_schema='snapshots', unique_key='customer_id', strategy='timestamp', updated_at='updated_at') }}
select * from {{ source('raw', 'customers') }}
{% endsnapshot %}
```

Exemplo de sintaxe tradicional de snapshot; versões recentes também oferecem configuração YAML. Verificar suporte do adaptador e tratamento de exclusões.

## 11. Testes e confiabilidade

Testes de dados do dbt identificam registros que violam condições. Em geral, uma consulta de teste que retorna linhas indica falhas.

| Teste | Objetivo |
|---|---|
| not_null | Ausência de nulos |
| unique | Unicidade de valores |
| accepted_values | Domínio permitido |
| relationships | Integridade referencial |
| singular | Regra SQL específica |
| generic customizado | Regra parametrizável e reutilizável |
| unit test | Validar lógica com entradas controladas, conforme versão |

```yaml
version: 2
models:
  - name: stg_orders
    description: Pedidos padronizados
    columns:
      - name: order_id
        data_tests:
          - not_null
          - unique
      - name: customer_id
        data_tests:
          - not_null
```

```sql
-- tests/no_negative_order_amount.sql
select * from {{ ref('stg_orders') }} where amount < 0
```

A regra de valor não negativo só é adequada se o domínio não permitir estornos ou créditos negativos.

```sql
-- macros/test_non_negative.sql
{% test non_negative(model, column_name) %}
select * from {{ model }} where {{ column_name }} < 0
{% endtest %}
```

### Hooks e triggers

Hooks executam SQL em momentos do ciclo do dbt (pre-hook, post-hook, on-run-start, on-run-end). Triggers de banco são mecanismos distintos, disparados por eventos no banco. Usar com cautela para evitar efeitos colaterais e dependências ocultas.

`dbt build` executa recursos selecionados e testes conforme dependências; `dbt test` executa testes. Definir severidade, alertas e critérios de bloqueio de deploy.

## 12. DataOps, linhagem e automação

DataOps aplica automação, colaboração, versionamento, monitoramento e melhoria contínua à entrega de dados.

```mermaid
flowchart LR
    A[Commit Git] --> B[CI - compilação e testes]
    B --> C[Revisão]
    C --> D[Deploy PROD]
    D --> E[Monitoramento]
    E --> F[Correções e evolução]
    F --> A
```

Separar DEV e PROD com targets, schemas e credenciais próprios. CI deve validar mudanças em ambiente isolado; CD promove versões aprovadas. Manter estratégia de rollback e reprocessamento.

### Linhagem e documentação

Data Lineage descreve origem, dependências e destinos dos dados. O dbt constrói um DAG com referências `ref()` e `source()`. A documentação gerada ajuda a identificar impactos de alterações, mas dependências externas não declaradas podem ficar ausentes.

```bash
dbt compile
dbt build --target dev
dbt docs generate
```

Artefatos úteis: `manifest.json` (estrutura e dependências), `run_results.json` (resultados de execução) e `catalog.json` (metadados coletados para documentação).

### Monitoramento e orquestração

Orquestrar a sequência: sincronização Airbyte bem-sucedida → validação da carga → transformação dbt → testes → disponibilização. Agendamento independente sem dependências pode produzir dados desatualizados.

Monitorar duração, falhas, volume, freshness, lag, custos, qualidade e disponibilidade. Alertas devem indicar impacto, responsável e procedimento de recuperação. `dbt source freshness` avalia atualidade de fontes configuradas; não substitui monitoramento completo.

## 13. BigQuery, Snowflake e integração

| Plataforma | Papel | Aspectos operacionais |
|---|---|---|
| BigQuery | Data Warehouse gerenciado no Google Cloud | Particionamento, clustering, custos por processamento ou capacidade |
| Snowflake | Plataforma analítica com computação e armazenamento separados | Virtual warehouses, auto-suspend, controle de créditos |
| Looker Studio | Visualização e relatórios | Conexão com modelos analíticos e métricas |

### Arquitetura integrada de referência

```mermaid
flowchart LR
    A[Banco fonte] --> B[Airbyte - EL]
    B --> C[Snowflake - Raw e Staging]
    C --> D[dbt - SQL e testes]
    D --> E[Snowflake - Data Warehouse]
    E --> F[Consumo analítico]
    G[Orquestrador] -.-> B
    G -.-> D
    H[Git e CI/CD] -.-> D
```

No cenário BigQuery da ementa, Python prepara a área de staging, dbt transforma e documenta modelos, e Looker Studio consome os dados. No projeto Snowflake, Airbyte realiza extração e carga, enquanto dbt e SQL constroem os modelos do DW.

### Segurança, recuperação e custos

- Usar RBAC/IAM, contas de serviço e menor privilégio.
- Separar ambientes, mascarar dados sensíveis e proteger segredos.
- Definir RPO (perda máxima tolerada) e RTO (tempo de recuperação).
- Planejar retenção, backup, recuperação e testes de restauração; recursos nativos dependem da plataforma e configuração.
- Reduzir scans desnecessários, controlar concorrência e dimensionar computação.
- Validar contagens, chaves, totais e freshness após cargas e migrações.

## 14. Laboratórios

A tabela resume os objetivos descritos na ementa, sem presumir resultados ou scripts não fornecidos.

| Lab | Tema | Conhecimentos para revisar |
|---|---|---|
| 1 | Movimentação entre bancos com Airbyte | Sources, destinations, streams, conexão, metadados e Job History |
| 2 | EL(T) com CDC | WAL, logical decoding, publicação e captura de mudanças |
| 3 | Sincronização incremental | Cursor, chave primária, replicação e modos de carga |
| 4 | SQL e otimização | Plano de execução, índices e desempenho |
| 5 | Analytics Engineering com Python, SQL e LLM | Automação de consultas, prompts e geração de insights |
| 6 | Deploy e re-deploy com dbt | Profiles, marts, materializações, incremental, full refresh e testes |
| 7 | Macros e refatoramento | Reutilização, hierarquia, targets DEV/PROD e deploy |
| 8 | Automação de testes | Testes nativos, customizados, hooks e migração |
| 9 | Python, dbt, BigQuery e Looker Studio | Staging, qualidade, linhagem, DW e BI |
| 10 | DataOps com Airbyte, dbt, SQL e Snowflake | ELT completo, backup, qualidade, orquestração e alertas |

## 15. Checklist de revisão

- [ ] Explicar ETL, ELT e Modern Data Stack.
- [ ] Configurar e diagnosticar uma conexão Airbyte.
- [ ] Diferenciar cursor, chave primária e estado de sincronização.
- [ ] Explicar WAL, logical decoding e CDC.
- [ ] Projetar cargas incrementais idempotentes e tratar dados atrasados.
- [ ] Aplicar CTEs, funções de janela, joins e merge.
- [ ] Interpretar planos de execução e avaliar índices.
- [ ] Diferenciar Data Engineering e Analytics Engineering.
- [ ] Criar projetos dbt, sources, modelos e dependências.
- [ ] Escolher materializações e avaliar full refresh.
- [ ] Implementar macros, snapshots e testes.
- [ ] Documentar modelos e interpretar linhagem.
- [ ] Separar DEV e PROD e aplicar CI/CD.
- [ ] Integrar Airbyte, dbt e warehouses na nuvem.
- [ ] Monitorar qualidade, custos e falhas.
- [ ] Usar LLMs para apoiar análises com validação e privacidade.

## 16. Referências

Documentações oficiais sugeridas para aprofundamento (links não verificados nesta elaboração):

- [Airbyte](https://docs.airbyte.com/)
- [dbt](https://docs.getdbt.com/)
- [PostgreSQL](https://www.postgresql.org/docs/)
- [Docker](https://docs.docker.com/)
- [BigQuery](https://cloud.google.com/bigquery/docs)
- [Snowflake](https://docs.snowflake.com/)
- [Looker Studio](https://cloud.google.com/looker/docs/studio)
- [Git](https://git-scm.com/doc)

---

**Nota:** exemplos ilustrativos não executados. Sintaxe, conectores, modos de sincronização e recursos variam por versão e plataforma. O material não substitui os scripts e instruções dos laboratórios originais.
