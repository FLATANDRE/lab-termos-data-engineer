# Bloco 3: data skew e backpressure

Laboratório para a pergunta do roteiro: **por que um pipeline fica lento ou trava mesmo com recursos sobrando?** O projeto demonstra distribuição desigual no Apache Spark e propagação de pressão numa fila Python. O Airflow orquestra, o SILO armazena os artefatos e uma tabela Iceberg registra métricas das execuções.

> **Status de validação neste ambiente:** os três testes da fila passaram e o Compose foi validado sintaticamente. A imagem não terminou de construir: o disco C: ficou sem espaço e o Docker reportou sistema de arquivos somente leitura. Spark, Airflow, SILO, Iceberg em S3 e History Server ainda precisam de um teste integrado após liberar espaço e restabelecer o Docker. Não é um resultado já comprovado para essas integrações.

## Arquitetura

```text
Iris (UCI; arquivo real com 150 registros)
   → Airflow: volume_fluxo_iris, execução manual
       → ingestão: armazena cópia da fonte no bucket SILO
       → Spark local: eventos sintéticos + join com chave quente
           → compara sem salting / com salting / AQE
           → event logs em volume → Spark History Server
       → Python: produtor rápido → fila → consumidor lento
           → compara fila ilimitada e limitada
       → PyIceberg: grava métricas em resultados.metricas
                    └→ dados e metadados Iceberg no SILO
                       catálogo SQL SQLite em volume local
```

SILO é um armazenamento compatível com S3, não um catálogo. O Iceberg é gravado **por PyIceberg**, não pelo Spark; não são usados conectores Iceberg do Spark nem catálogo REST. O Spark processa os dados em `local[4]` dentro do contêiner Airflow — não é um cluster distribuído. As filas são uma analogia reproduzível; não representam Flink, Kafka ou o mecanismo de rate limiting do Spark Structured Streaming.

## Versões

Disponíveis/consultadas em **02/12/2026**:

| Ferramenta | Versão escolhida | Função |
|---|---|---|
| Apache Airflow | 3.4.0, Python 3.12 | Orquestração |
| Apache Spark / PySpark | 4.3.0 | Join, shuffle, interface e History Server |
| Eclipse Temurin JRE | 25.0.5.1+2 | JVM compatível com Spark 4.3 |
| SILO / PGSTY | `RELEASE.2026-11-12T00-00-00Z` | Objetos S3 |
| PyIceberg | 0.12.0 | Tabela Iceberg de métricas |
| PyArrow | 26.0.1 | Dados Iceberg, Parquet e S3 |
| Boto3 | 1.44.18 | Fonte e relatórios JSON no SILO |

As dependências diretas e tags estão fixadas. Dependências transitivas e digests das imagens não estão congelados; a atualização posterior requer novos testes. O catálogo SQLite e o Airflow standalone são escolhas simplificadas para laboratório.

## Fonte dos dados

Fisher, R. (1936). *Iris* [Dataset]. UCI Machine Learning Repository. [DOI 10.24432/C56C76](https://doi.org/10.24432/C56C76), [página e licença CC BY 4.0](https://archive.ics.uci.edu/dataset/53/iris), [arquivo original](https://archive.ics.uci.edu/ml/machine-learning-databases/iris/iris.data). Cópia local: `data/iris.data`, SHA-256 `6f608b71a7317216319b4d27b4d9bc84e6abd734eda7872b71a458569e2656c0`.

O Iris original tem apenas 150 plantas. Para criar carga, o experimento **repete as amostras e cria 300 mil eventos sintéticos**. Um `event_id`, um sensor e a relação com uma dimensão são artificiais; 90% dos eventos recebem `sensor_quente`. As medidas originais e a espécie são preservadas, mas os eventos **não representam 300 mil observações reais**. Na fila, os mesmos registros são combinados com bytes artificiais para visualizar o consumo do buffer.

## Como executar

1. Inicie o Docker Desktop e confirme que há espaço em disco para a imagem Spark e os dados de execução; disponibilize, como ponto de partida, pelo menos **8 GB de espaço livre e 6 GB de memória para o Docker**. Esses números são orientativos, não um dimensionamento de produção. Confira as portas 8180, 4040, 9100, 9101 e 18080.
2. No PowerShell, na pasta `volume-fluxo-lab`:

   ```powershell
   docker compose up --build -d
   docker compose logs -f airflow
   ```

3. Aguarde `Airflow is ready`; a senha gerada do usuário `admin` aparece no primeiro log. Depois, pode consultá-la com:

   ```powershell
   docker compose exec airflow cat /opt/airflow/simple_auth_manager_passwords.json.generated
   ```

4. Abra [Airflow](http://localhost:8180), habilite `volume_fluxo_iris` e use **Trigger DAG** com `{}`. As quatro tarefas executam em sequência: `ingestao`, `demonstrar_skew`, `demonstrar_backpressure`, `publicar_iceberg`. Na aba **Grid**, abra os logs de cada tarefa. Se o SILO ainda não estiver pronto, aguarde e reexecute.
5. Abra [Spark History Server](http://localhost:18080); após a conclusão do Spark, aguarde até alguns segundos para a aplicação aparecer. Abra `bloco3-skew-iris`, depois **Jobs**, **Stages** e **SQL**. Enquanto a tarefa roda, a interface ativa pode estar em [localhost:4040](http://localhost:4040).
6. Abra o [console SILO](http://localhost:9101), com `labadmin` / `lab-password-123`. No bucket `volume-fluxo-lab`, examine `bronze/iris.data`, `resultados/<chave>/skew.json`, `resultados/<chave>/backpressure.json` e `warehouse/`. A chave da execução aparece no log de `ingestao`.

A DAG não aceita parâmetros arbitrários: as configurações de tamanho estão no código. Só uma execução da DAG pode estar ativa por vez. Execuções diferentes têm chaves diferentes e mantêm seus relatórios. `docker compose down` para/remove os serviços e rede **sem remover os volumes**; a exclusão intencional de volumes apagaria dados, catálogo, histórico Spark e/ou estado do Airflow.

### Inspecionar tabela Iceberg

Depois de a tarefa `publicar_iceberg` terminar:

```powershell
docker compose exec airflow python -c "import storage; t=storage.catalog().load_table('resultados.metricas'); print(t.schema()); print(t.scan().to_arrow().to_pylist())"
```

Cada linha tem chave da execução, experimento, cenário, métrica e valor numérico. A substituição por chave na publicação evita duplicação em retries sequenciais desta tarefa; não há garantia para concorrência distribuída ou atomicidade entre JSON, Bronze e Iceberg.

## Experimento 1 — skew

`skew.py` executa:

1. Criação e cache dos eventos. Os 11 sensores são contados; `sensor_quente` deve responder por 90%.
2. Distribuição de linhas após `repartition(16, sensor)`; imprime o vetor das 16 partições, máximo, mediana e maior fração.
3. Join com dimensão única por sensor, broadcast automático e AQE desligados para expor o shuffle. A junção pequena inicial com o Iris usa broadcast explícito; ela não é o join medido.
4. **Salting determinístico:** o evento quente recebe um `salt` de 0 a 15 baseado no `event_id`; apenas a linha quente da dimensão é replicada 16 vezes. O join usa `(sensor, salt)`. Exibe novamente os tamanhos e o plano físico. A distribuição pode não ficar perfeitamente uniforme porque salts podem cair na mesma partição.
5. Liga **AQE** separadamente e repete o join sem salt. Para possibilitar observação em volume pequeno, usa limiares didáticos: fator 2, limiar 64 KiB, tamanho indicativo 16 KiB, coalescência desativada e `forceOptimizeSkewedJoin=true`. O código imprime o plano físico executado e `aqe_skew_identificado_no_plano`; `false` significa que não foi identificada uma indicação de skew no plano — não se deve afirmar que o AQE dividiu a partição apenas porque foi ligado.
6. Compara os resultados agrupados por sensor/grupo/espécie dos três joins e falha caso sejam diferentes. Isso detecta multiplicação/perda de registros causada por salting incorreto.

Os vetores são contagens obtidas em uma **repartição separada de diagnóstico**, não métricas reais de bytes lidos ou da duração de cada tarefa do join. O History Server mostra as tarefas e métricas efetivas do Spark: examine sobretudo **Shuffle Read**, duração, mediana e máximo no estágio do join; o plano e o job group ajudam a localizar os experimentos. As medições de `tempo_join_s` incluem planejamento/execução/coleta e são influenciadas por aquecimento, cache, concorrência e pela máquina. **Não prometem ganho de tempo**; salting pode custar mais que o join simples neste volume.

Na configuração padrão do Spark 4.3, AQE e skew join ficam ativos; o particionamento precisa superar **ambos** 5 vezes a mediana e 256 MiB. Este laboratório altera deliberadamente os limites. Para uma dimensão tão pequena, um broadcast join real frequentemente é a primeira opção; ele foi desativado no join medido para tornar o skew visível. Veja a [documentação Spark 4.3](https://spark.apache.org/docs/4.3.0/sql-performance-tuning.html#optimizing-skew-join).

## Experimento 2 — backpressure

`backpressure.py` executa dois testes finitos, com 600 itens, consumidor com espera de 2 ms e payload artificial de 16 KiB:

- **Ilimitada:** `Queue(maxsize=0)`; o produtor tende a terminar rapidamente e os itens ficam em memória.
- **Limitada:** `Queue(maxsize=20)`; quando a fila enche, `put` bloqueia o produtor até o consumidor liberar espaço.

Os logs e JSON mostram produzidas/consumidas, pico amostrado da fila, tempo acumulado dentro de `put`, número de `put` acima de 1 ms, duração e pico do `tracemalloc`. Todos os IDs devem ser consumidos uma vez e em ordem. A contagem da fila é uma amostra sujeita à concorrência; tempo em `put` inclui overhead, e `tracemalloc` mede alocações rastreadas do processo Python, **não RSS total**. Tempos e picos variam por sistema.

A fila ilustra um **sinal de pressão local por bloqueio**. Em produção, fontes que não aceitam desaceleração exigem buffers limitados, persistência ou política de descarte. Flink tem backpressure propagado entre operadores; Spark Structured Streaming oferece controle de taxa na entrada, como `maxOffsetsPerTrigger` no conector Kafka. Essas abordagens não são equivalentes entre si nem implementadas aqui.

## Testes locais da fila

Os testes não exigem Spark, Airflow, SILO, Iceberg ou internet. Na pasta do projeto:

```powershell
python -m unittest discover -s tests -v
```

Para a execução local completa sem Docker, use Linux ou WSL2, Python 3.11–3.14 e Java 17/21/25; instale `requirements.txt` em um ambiente virtual e execute `python run_local.py tudo`. Os resultados ficarão em `.lab-state/` com armazenamento local em vez de SILO. `python run_local.py backpressure` e `python run_local.py skew --rows 50000` executam as partes separadamente; publicar no Iceberg local ocorre com `tudo`. Para incluir o teste de integração Spark, execute no Linux/WSL `RUN_SPARK_INTEGRATION=1 python -m unittest discover -s tests -v`. A execução completa e Spark local **não foram validados neste ambiente**.

## Roteiro para gravação

- Gancho: várias tarefas terminam, uma recebe a maior parte do trabalho e prolonga o estágio.
- Mostrar os 90% da chave quente, o vetor e o plano de join; abrir o estágio no History Server e ordenar por duração e shuffle.
- Aplicar salting; explicar replicação da dimensão e comparar os vetores, os planos e a igualdade dos resultados.
- Ligar AQE com limiares de laboratório; verificar o plano executado antes de afirmar que houve divisão. Citar os padrões reais e mostrar broadcast como alternativa.
- Apresentar a fila como torneira, buffer e ralo: ilimitada acumula; limitada bloqueia o produtor. Comparar pico da fila, memória rastreada e tempo em `put`.
- Conectar os tópicos: uma partição quente pode produzir um gargalo localizado e contribuir para pressão a montante em sistemas que propagam backpressure. Skew, tamanho inadequado de partições e falta de recursos não são sinônimos.

## Segurança e limitações

Credenciais e HTTP são exclusivamente locais; as portas estão vinculadas a `127.0.0.1`. Não use este ambiente em produção. Não há TLS, autenticação granular, cluster Spark, Kafka, Flink, orquestração distribuída, alertas, controle de concorrência entre clientes externos ou backups. O event log fica num volume Docker compartilhado, não no bucket SILO. Para uso real, complemente com catálogo compartilhado, observabilidade, segurança, persistência, testes de recuperação e controle de custo.

## Referências

- [Spark 4.3 performance tuning](https://spark.apache.org/docs/4.3.0/sql-performance-tuning.html) e [monitoramento](https://spark.apache.org/docs/4.3.0/monitoring.html).
- [Flink: Monitoring Back Pressure](https://nightlies.apache.org/flink/flink-docs-stable/docs/ops/monitoring/back_pressure/).
- [Spark Structured Streaming + Kafka](https://spark.apache.org/docs/4.3.0/streaming/structured-streaming-kafka-integration.html).
- [Airflow Quick Start](https://airflow.apache.org/docs/apache-airflow/stable/start.html), [SILO PGSTY](https://github.com/pgsty/silo), [PyIceberg API](https://py.iceberg.apache.org/api/).
- [Apache Spark releases](https://spark.apache.org/news/) e [Temurin 25.0.5.1](https://adoptium.net/news/2026/11/temurin-november-2026-cspu-java4shell).
