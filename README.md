<div align="center">

<img src="assets/hero.svg" width="100%" alt="Bruno Suassuna, Engenheiro de Dados"/>

<br/>

<a href="https://brunosuassuna.github.io/"><img src="https://img.shields.io/badge/PORTFÓLIO-0A62C9?style=for-the-badge&logo=googlechrome&logoColor=white&labelColor=060D1A" alt="Portfólio"/></a>
<a href="https://www.linkedin.com/in/brunosuassuna"><img src="https://img.shields.io/badge/LINKEDIN-0A66C2?style=for-the-badge&logo=linkedin&logoColor=white&labelColor=060D1A" alt="LinkedIn"/></a>
<a href="mailto:brunosuassuna.dev@gmail.com"><img src="https://img.shields.io/badge/E--MAIL-EA4335?style=for-the-badge&logo=gmail&logoColor=white&labelColor=060D1A" alt="E-mail"/></a>
<a href="https://github.com/brunosuassuna?tab=repositories"><img src="https://img.shields.io/badge/REPOSITÓRIOS-181717?style=for-the-badge&logo=github&logoColor=white&labelColor=060D1A" alt="Repositórios"/></a>

<br/>

<img src="assets/stats.svg" width="100%" alt="2 anos em engenharia de dados, Medallion, 16 projetos, 2 dashboards no ar"/>

</div>

<br/>

<div align="center"><img src="assets/b-overview.svg" width="100%" alt="Visão geral"/></div>

<br/>

| Resumo | |
|:--|:--|
| **Cargo** | Engenheiro de Dados, 2 anos de experiência |
| **No dia a dia** | Azure Data Factory · Databricks · **Snowflake** · Azure DevOps · Power BI · Python · SQL · PySpark · Delta Lake |
| **Especialidade** | Lakehouse com arquitetura Medallion (Bronze → Silver → Gold) |
| **Local** | João Pessoa, PB |
| **Idiomas** | Português (nativo) · Espanhol (avançado) · Inglês (básico) |
| **Formação** | Pós em Ciência de Dados e Analytics (PUC-Rio) · Análise e Desenvolvimento de Sistemas (Unipê) |

**English:** Data Engineer with 2 years of experience, based in Brazil. I build cloud data pipelines on **Azure**, **Databricks** and **Snowflake**, using a **Medallion lakehouse** approach with Delta Lake and PySpark. Day to day: Azure Data Factory, Azure DevOps and Power BI. Below you will find two live dashboards built on public APIs, plus my Databricks and PySpark projects.

<br/>

<div align="center"><img src="assets/b-exp.svg" width="100%" alt="O que eu entrego"/></div>

<br/>

- Pipelines de ingestão e transformação com **Azure Data Factory** e **Databricks**, organizados em camadas Medallion, para operações de um cliente corporativo.
- Camada Gold em **Delta Lake** e **Snowflake**, entregue como datasets para dashboards em **Power BI**.
- Versionamento e deploy de pipelines com **Azure DevOps**.

<!-- Dica: acrescente 1 número verdadeiro por bullet (tempo de refresh, nº de pipelines, volume, redução de falhas). Não cite cliente nem dado confidencial. -->

<br/>

<div align="center"><img src="assets/b-arch.svg" width="100%" alt="Como eu construo pipelines"/></div>

<div align="center">

<img src="assets/architecture.svg" width="100%" alt="Arquitetura: Fontes, Orquestrador, Bronze, Silver, Gold, Dataset, Power BI e MLflow"/>

</div>

Esta é a arquitetura que uso no trabalho, mostrada de forma ilustrativa. Cada camada tem uma responsabilidade clara. Abra uma delas para ver o que acontece ali e um exemplo em PySpark.

<details>
<summary><b>Bronze</b> · o dado bruto, do jeito que chegou</summary>

<br/>

| Item | Detalhes |
|:--|:--|
| **O que faz** | Ingestão incremental do dado original em Delta, com data e arquivo de origem. Nada é descartado, então dá para reprocessar. |
| **Ferramentas** | Databricks (Auto Loader) · Delta Lake · PySpark |

```python
from pyspark.sql import functions as F

(spark.readStream.format("cloudFiles")
    .option("cloudFiles.format", "json")
    .option("cloudFiles.schemaLocation", "/Volumes/<catalogo>/<schema>/_schemas/pedidos")
    .load("abfss://raw@<storage>.dfs.core.windows.net/pedidos/")
    .withColumn("_ingested_at", F.current_timestamp())
    .withColumn("_source_file", F.col("_metadata.file_path"))
    .writeStream
    .option("checkpointLocation", "/Volumes/<catalogo>/<schema>/_checkpoints/bronze_pedidos")
    .trigger(availableNow=True)   # processa só o que é novo e encerra
    .toTable("bronze.pedidos"))
```

</details>

<details>
<summary><b>Silver</b> · o dado limpo e confiável</summary>

<br/>

| Item | Detalhes |
|:--|:--|
| **O que faz** | Deduplica (mantém o registro mais recente), corrige tipos, filtra inválidos e faz upsert idempotente com `MERGE`. |
| **Ferramentas** | Databricks · Delta Lake · PySpark |

```python
from delta.tables import DeltaTable
from pyspark.sql import functions as F, Window

mais_recente = Window.partitionBy("pedido_id").orderBy(F.col("_ingested_at").desc())

novos = (spark.read.table("bronze.pedidos")
    .withColumn("rn", F.row_number().over(mais_recente))
    .filter("rn = 1").drop("rn")
    .withColumn("valor", F.col("valor").cast("decimal(12,2)"))
    .withColumn("data_pedido", F.to_date("data_pedido"))
    .filter(F.col("valor") > 0))

(DeltaTable.forName(spark, "silver.pedidos").alias("t")
    .merge(novos.alias("s"), "t.pedido_id = s.pedido_id")
    .whenMatchedUpdateAll()
    .whenNotMatchedInsertAll()
    .execute())
```

</details>

<details>
<summary><b>Gold</b> · tabelas prontas para o negócio</summary>

<br/>

| Item | Detalhes |
|:--|:--|
| **O que faz** | Métricas e KPIs calculados uma vez e usados por todo mundo, em tabelas simples para BI. |
| **Ferramentas** | Delta Lake · SQL · PySpark · Power BI |

```python
from pyspark.sql import functions as F

gold = (spark.read.table("silver.pedidos")
    .groupBy("data_pedido", "canal")
    .agg(F.sum("valor").alias("receita"),
         F.countDistinct("pedido_id").alias("pedidos")))

gold.write.format("delta").mode("overwrite").saveAsTable("gold.receita_diaria")
```

</details>

> Quer ver rodando? No [portfólio](https://brunosuassuna.github.io/) tem uma demo em que um pequeno conjunto de pedidos passa por Bronze, Silver e Gold direto no navegador.

<br/>

<div align="center"><img src="assets/b-projects.svg" width="100%" alt="Projetos em destaque"/></div>

<div align="center">

<a href="https://brunosuassuna.github.io/economia-dashboard/"><img width="49%" src="assets/card-1.svg" alt="Economia do Brasil em dados: dashboard no ar"/></a>
<a href="https://brunosuassuna.github.io/brasileirao-dashboard/"><img width="49%" src="assets/card-2.svg" alt="Brasileirão em dados: dashboard no ar"/></a>
<a href="https://github.com/brunosuassuna/MVP-Engenharia-de-Dados"><img width="49%" src="assets/card-3.svg" alt="MVP Engenharia de Dados"/></a>
<a href="https://github.com/brunosuassuna/Analise-de-Criptomoedas-Bitcoin-Ethereum"><img width="49%" src="assets/card-4.svg" alt="Criptomoedas BTC e ETH"/></a>
<a href="https://github.com/brunosuassuna/Analise-de-Corridas-de-Taxi-em-NYC"><img width="49%" src="assets/card-5.svg" alt="NYC Taxi"/></a>
<a href="https://github.com/brunosuassuna/API_Gerenciamento_Usuarios"><img width="49%" src="assets/card-6.svg" alt="API de Gestão de Usuários"/></a>

</div>

<details>
<summary><b>Problema, o que construí e stack de cada projeto</b></summary>

<br/>

| Projeto | Problema | O que construí |
|:--|:--|:--|
| [**Economia do Brasil em dados**](https://github.com/brunosuassuna/economia-dashboard) | Mostrar como inflação, Selic e dólar se relacionam, com dado sempre atual | Dashboard de 6 abas que busca 12 séries em paralelo na API do Banco Central a cada visita, com cálculos em funções puras, testes e CI no GitHub Actions |
| [**Brasileirão em dados**](https://github.com/brunosuassuna/brasileirao-dashboard) | Acompanhar três temporadas da Série A sem depender de base própria | Dashboard de 5 abas que busca os jogos na API da ESPN e calcula classificação, posição por rodada e artilharia no navegador |
| [**MVP Engenharia de Dados**](https://github.com/brunosuassuna/MVP-Engenharia-de-Dados) | Entender a demanda de um sistema de bike sharing | ETL e modelagem em tabelas SQL no Databricks, com análise de sazonalidade, clima e horários de pico |
| [**Criptomoedas BTC e ETH**](https://github.com/brunosuassuna/Analise-de-Criptomoedas-Bitcoin-Ethereum) | Analisar o mercado com dados sempre atualizados | Coleta automatizada via API CoinGecko, processamento em PySpark, armazenamento em Delta Lake e modelos de previsão (ARIMA e Prophet) |
| [**NYC Taxi**](https://github.com/brunosuassuna/Analise-de-Corridas-de-Taxi-em-NYC) | Extrair padrões de demanda das corridas de táxi | Análise com PySpark no Databricks: volume por hora e mês, receita média por região |
| [**API de Gestão de Usuários**](https://github.com/brunosuassuna/API_Gerenciamento_Usuarios) | Gerenciar usuários por uma API | API REST com Django e Django REST Framework: CRUD completo de usuários |

</details>

<details>
<summary><b>Outros projetos</b></summary>

<br/>

| Projeto | O que construí |
|:--|:--|
| [Análise de Vendas](https://github.com/brunosuassuna/Analise-de-Vendas) | Dados de vendas sintéticos processados com PySpark, métricas de negócio (receita, ticket médio, receita por cliente) e gráficos com Plotly |
| [Qualidade de Vinhos](https://github.com/brunosuassuna/Analise-Qualidade-de-Vinhos) | Preparação e análise com PySpark no Databricks e classificação de qualidade com Random Forest (78% de acurácia) |
| [Séries Temporais](https://github.com/brunosuassuna/Analise-Temporal-de-Passageiros-Aereos) | Decomposição da série e previsão de passageiros aéreos com Holt-Winters |
| [COVID-19 Global](https://github.com/brunosuassuna/COVID-19-Global-Data-Analysis) | Análise exploratória dos dados globais do Our World in Data, com foco no Brasil |
| [Premier League 2023/24](https://github.com/brunosuassuna/premier-league-analysis) | Classificação, artilheiros e assistências a partir da API Football-Data.org |
| [Acidentes de Trânsito no Brasil](https://github.com/brunosuassuna/Analise-Acidentes-Transito-Brasil) | Processamento e visualizações interativas dos acidentes de 2025 |
| [Desempenho escolar em Matemática](https://github.com/brunosuassuna/MVP-Analise_de_Dados_e_Boas_Praticas) | Análise e modelagem preditiva com Scikit-learn |
| [Performance de hardware](https://github.com/brunosuassuna/MVP-Disciplina-Sprint-Machine-Learning-Analytics) | Regressão para prever a performance relativa de computadores (UCI) |
| [Brothers Learning](https://github.com/brunosuassuna/Brothers-Learning) | Plataforma de ensino a distância em Laravel |
| [Brothers Play](https://github.com/brunosuassuna/Projeto-Brothers-Play) | App Android de streaming de filmes em Java |

</details>

<br/>

<div align="center"><img src="assets/b-stack.svg" width="100%" alt="Stack"/></div>

<div align="center">

<img src="assets/stack.svg" width="100%" alt="Uso diário: Azure Data Factory, Databricks, Snowflake, Azure DevOps, Power BI, Python, SQL, PySpark, Delta Lake. Usei em projetos: Pandas, Plotly, Scikit-learn, Statsmodels, Prophet, Django, JavaScript, GitHub Actions, Laravel, Java, Matplotlib"/>

</div>

<br/>

<div align="center"><img src="assets/b-edu.svg" width="100%" alt="Formação e certificações"/></div>

<br/>

| Formação | Instituição |
|:--|:--|
| Pós-graduação em Ciência de Dados e Analytics | PUC-Rio |
| Análise e Desenvolvimento de Sistemas | Unipê |

<!-- Quando escolher a próxima certificação, acrescente uma linha: | **Nome da certificação** | Em preparação | -->

<details>
<summary><b>Cursos concluídos</b></summary>

<br/>

- [Databricks e Azure Data Factory](https://www.alura.com.br/certificados/f7f1b321-c941-400f-9e69-b0884846dddd), Alura
- [Fundamentos de Engenharia de Dados](https://www.datascienceacademy.com.br/certificados/6400288ed95562f1e20b5169), Data Science Academy
- [Formação Data Science](https://www.alura.com.br/certificados/5b4e3bf7-0adf-4a17-8aa7-6455fe7cdee1), Alura
- [Data Science: Regressão Linear](https://www.alura.com.br/certificados/616d92b5-d324-4b61-937c-e90d710cf3a0), Alura
- [Governança de Dados: Conceitos Fundamentais](https://www.alura.com.br/certificados/2dcf795f-f659-4eae-b4d3-1824b8575e0c), Alura

</details>

<br/>

<div align="center"><img src="assets/b-contact.svg" width="100%" alt="Vamos conversar sobre dados"/></div>

<div align="center">

<br/>

Gosto de trocar ideias sobre **engenharia de dados, Azure, Databricks, Snowflake e PySpark**. Fique à vontade para me chamar.

<br/>

<a href="https://www.linkedin.com/in/brunosuassuna"><img src="https://img.shields.io/badge/Falar_no_LinkedIn-0A66C2?style=for-the-badge&logo=linkedin&logoColor=white" alt="LinkedIn"/></a>
<a href="mailto:brunosuassuna.dev@gmail.com"><img src="https://img.shields.io/badge/Enviar_e--mail-EA4335?style=for-the-badge&logo=gmail&logoColor=white" alt="E-mail"/></a>
<a href="https://brunosuassuna.github.io/"><img src="https://img.shields.io/badge/Ver_portfólio-0A62C9?style=for-the-badge&logo=googlechrome&logoColor=white" alt="Portfólio"/></a>

</div>
