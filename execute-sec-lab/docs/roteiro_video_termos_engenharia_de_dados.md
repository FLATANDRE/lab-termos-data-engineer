# Roteiro de vídeo: 6 termos de Engenharia de Dados que todo pipeline em produção cobra

Formato: YouTube, até 30 minutos. Roteiro por tópicos, sem falas e sem marcação de tempo.
Origem da ideia: imagem "Você conhece estes termos da Engenharia de Dados?" (Dry run, Backfill, Idempotência, Schema drift, Data skew, Backpressure).

Título sugerido: **Dry run, backfill, idempotência, schema drift, data skew e backpressure: os termos que separam um script de um pipeline de produção**

Títulos alternativos:
- 6 conceitos de Engenharia de Dados que você só aprende quando o pipeline quebra
- Do script ao pipeline confiável: 6 termos explicados com exemplos práticos

---

## Lógica do roteiro

Os seis termos foram reorganizados em três blocos, para o vídeo ter uma narrativa em vez de uma lista:

| Bloco | Pergunta que responde | Termos |
|---|---|---|
| 1. Executar com segurança | Posso rodar, reexecutar e reprocessar sem medo? | Dry run, Idempotência, Backfill |
| 2. Os dados mudam | O que acontece quando a fonte muda sem avisar? | Schema drift |
| 3. Volume e fluxo | Por que o pipeline fica lento ou trava mesmo com recurso sobrando? | Data skew, Backpressure |

A ordem difere da imagem de propósito: idempotência vem antes de backfill porque um backfill seguro depende dela.

---

## 1. Abertura (gancho)

- Cenário de gancho: pipeline que rodou "bem" na sexta e na segunda tem linhas duplicadas, uma coluna nova na fonte e um job que não termina.
- Promessa do vídeo: seis termos que aparecem em entrevistas, em post-mortems e em documentação de Airflow, Spark, Flink e Delta Lake.
- Mapa do vídeo: os três blocos acima.
- Combinar com o público: exemplos em Python/SQL, Airflow, Spark e Delta Lake; os conceitos valem para qualquer stack.
- Observação de produção: o canal tem laboratórios ETL/ELT. Os exemplos podem ser reproduzidos com os mesmos laboratórios (ver sugestões de demonstração em cada tópico).

## 2. Bloco 1, Tópico 1: Dry run

- Definição: executar o fluxo para validar e estimar, sem produzir efeitos colaterais (sem gravar, sem cobrar, sem alterar estado).
- Por que importa: reduz risco e custo antes de uma execução cara ou irreversível.
- Exemplos reais (mostrar que o mesmo nome cobre coisas diferentes):
  - BigQuery: o dry run valida a consulta e estima bytes processados e custo, sem consumir slots e sem custo. Limitação: consultas federadas podem reportar 0 bytes e tabelas com row-level security sempre reportam 0 bytes.
  - Airflow: o backfill tem opção de dry run que lista as datas para as quais seriam criadas execuções.
  - dbt: a flag `--empty` roda o SQL do modelo com refs e sources limitados a zero linhas; valida dependências e se o modelo compila e executa, mas não é um dry run completo. Existe discussão aberta pedindo um dry run "de verdade" no dbt (mostrar como exemplo de que o termo não é padronizado).
  - Comparação rápida com ferramentas de infraestrutura (plano antes de aplicar), como analogia.
- Dry run versus teste: dry run valida o que seria feito; teste valida se está correto.
- Armadilhas: estimativa não é garantia; dry run que ainda grava logs, métricas ou estado; falsa sensação de segurança.
- Boa prática: dry run obrigatório antes de backfill, de migração e de qualquer carga que sobrescreve dados.
- Demonstração sugerida: dry run de uma consulta no BigQuery (ou parâmetro `--dry-run` no script do laboratório) mostrando bytes estimados.

## 3. Bloco 1, Tópico 2: Idempotência

- Definição: executar a mesma operação uma ou N vezes produz o mesmo resultado final.
- Por que existe: retry automático, reexecução manual, falha no meio do caminho, entrega "at-least-once".
- Relação com Airflow: as boas práticas oficiais pedem tratar tarefas como transações de banco, nunca gerar resultados incompletos, não usar INSERT em reexecução (usar UPSERT) e não depender de `now()` no cálculo.
- Padrões para tornar um pipeline idempotente:
  - Ler e gravar por partição (por exemplo, usando o `data_interval_start`), nunca "o dado mais recente".
  - Sobrescrita de partição (overwrite por data) em vez de append cego.
  - MERGE/UPSERT por chave de negócio.
  - Chave de deduplicação e controle de lote processado (exemplo em streaming: Delta com `foreachBatch` e MERGE para escritas idempotentes).
  - Escrita em área temporária seguida de troca atômica (staging e swap).
  - Evitar valores dependentes do relógio (`now()`, `datetime.today()`) e de ordem não determinística.
- Anti-exemplos: `INSERT INTO ... SELECT` sem controle; geração de UUID novo a cada execução; arquivo de saída com timestamp no nome.
- Conceito relacionado: idempotência não é o mesmo que "exactly-once"; em sistemas distribuídos, idempotência (deduplicação) é a forma prática de obter o efeito de exactly-once sobre entrega at-least-once. Fundamento teórico em Kleppmann (livro e artigo listados na bibliografia).
- Demonstração sugerida: rodar o mesmo job duas vezes. Versão ruim (append): linhas duplicam. Versão boa (overwrite de partição ou MERGE): resultado idêntico.
- Frase de fechamento do tópico: "Se você não consegue reexecutar com segurança, você não tem um pipeline, tem uma aposta."

## 4. Bloco 1, Tópico 3: Backfill

- Definição: reprocessar ou carregar o passado (criar execuções para datas anteriores de um pipeline).
- Quando usar: correção de bug de lógica, nova coluna ou nova regra de negócio, nova fonte com histórico, falha prolongada, migração de plataforma.
- Como o Airflow trata: intervalo de datas (início e fim) com execuções criadas conforme o agendamento; só faz sentido para Dags com agendamento temporal. Opções importantes:
  - Comportamento de reprocessamento: apenas execuções ausentes, ausentes e com erro, ou todas.
  - Máximo de execuções simultâneas (para não sobrecarregar a fonte e o destino).
  - Executar do mais recente para o mais antigo.
  - Dry run do backfill.
- Relação direta com idempotência: sem idempotência, o backfill duplica ou corrompe o histórico.
- Pontos de atenção:
  - Carga na fonte (limites de API e de banco de produção) e custo no destino.
  - Particionamento correto e janelas de reprocessamento.
  - Dados que mudam com o tempo na fonte (o backfill de hoje pode não reproduzir o que foi lido no passado); mencionar a necessidade de versionar ou usar snapshots.
  - Concorrência entre backfill e execução diária normal.
  - Validação: comparar contagens e somatórios antes e depois.
- Roteiro de um backfill seguro (checklist): dry run, teste em um período pequeno, execução em lotes com limite de concorrência, validação de qualidade, registro (log e linhagem) do que foi reprocessado.
- Demonstração sugerida: backfill de 7 dias no Airflow (ou em script com parâmetro de data) rodando duas vezes e mostrando que o resultado é o mesmo.

## 5. Bloco 2, Tópico 4: Schema drift

- Definição: mudança no esquema da fonte (colunas adicionadas, removidas, renomeadas ou com tipo alterado) sem que o pipeline seja atualizado.
- Tipos de mudança e risco de cada uma:
  - Coluna nova: normalmente benigna, mas pode ser ignorada ou quebrar a escrita.
  - Coluna removida ou renomeada: quebra consultas e pode gerar nulos silenciosos.
  - Mudança de tipo: perda de precisão, falha de cast, dados rejeitados.
  - Mudança semântica (mesmo nome, outro significado): a mais perigosa, pois nenhuma ferramenta detecta sozinha.
- Duas filosofias, mostrar com exemplos reais:
  - Tolerar a mudança: no Azure Data Factory, a opção "Allow schema drift" lê e repassa campos novos (por padrão como string, com opção de inferir tipos), com mapeamento baseado em regras e padrões de coluna.
  - Impor o contrato: no Delta Lake, a imposição de esquema (schema enforcement) rejeita escritas incompatíveis; a evolução de esquema (`mergeSchema`, `autoMerge`) é uma decisão explícita.
- Estratégias de defesa:
  - Contrato de dados entre produtor e consumidor.
  - Detecção na ingestão: comparar o esquema recebido com o esperado e alertar.
  - Camadas (arquitetura medalhão): Bronze tolerante e Silver/Gold com contrato rígido.
  - Quarentena (dead-letter) para registros que não se encaixam.
  - Testes de qualidade e alertas (por exemplo, testes de esquema e de nulos).
  - Registro de esquema (schema registry) para eventos e formatos como Avro e Protobuf.
- Conexão com o canal: governança de dados, metadados e qualidade (papéis de dono do dado e do esquema).
- Demonstração sugerida: adicionar uma coluna e mudar um tipo no arquivo de origem; mostrar a falha com enforcement e a evolução controlada com `mergeSchema`.

## 6. Bloco 3, Tópico 5: Data skew

- Definição: distribuição desigual dos dados entre partições, de modo que poucas tarefas recebem a maior parte do trabalho.
- Sintoma típico: 199 tarefas terminam em segundos e uma fica horas; estágio travado em 99%; estouro de memória em um executor; custo alto com cluster ocioso.
- Causas comuns: chaves "quentes" (por exemplo, cliente "desconhecido", valor nulo ou padrão), joins e agregações (group by) em chaves muito concentradas, particionamento por coluna com baixa cardinalidade ou muito desbalanceada.
- Como diagnosticar: Spark UI (duração e tamanho de entrada por tarefa, shuffle read por tarefa), contagem por chave (top N chaves), métricas de mediana versus máximo.
- Como tratar (do mais simples ao mais elaborado):
  - Filtrar ou tratar nulos e valores padrão antes do join.
  - Adaptive Query Execution: o Spark divide partições assimétricas em joins sort-merge quando o AQE e o skew join estão habilitados; a partição precisa superar 5 vezes a mediana (padrão) e o limite em bytes (padrão 256 MB).
  - Broadcast join da tabela pequena.
  - Pré-agregação antes do join.
  - Salting: adicionar um sufixo aleatório à chave quente e replicar o outro lado.
  - Reparticionar por uma chave melhor (atenção: reparticionar pela própria chave quente não resolve).
- Observação importante: skew de dados (valores desiguais) é diferente de skew de partições mal dimensionadas, e ambos diferem de falta de recursos.
- Demonstração sugerida: gerar dataset com 80% das linhas em uma chave, rodar o join e mostrar a Spark UI; depois aplicar AQE e salting e comparar.

## 7. Bloco 3, Tópico 6: Backpressure

- Definição: mecanismo pelo qual um consumidor lento sinaliza ao produtor para reduzir a velocidade, evitando estouro de memória e perda de dados.
- Analogia: pia com ralo pequeno e torneira aberta; ou fila de caixa de supermercado.
- Como funciona em streaming:
  - Flink: a tarefa está com backpressure quando fica sem buffers de saída; a interface mostra tempo ocupado, ocioso e sob backpressure (somam cerca de 1000 ms por segundo); o status vai de OK a LOW e HIGH por faixas percentuais; a pressão se propaga de volta até a fonte.
  - Reactive Streams: o assinante solicita quantos elementos consegue tratar e o publicador não pode emitir mais do que o solicitado; fontes que não podem desacelerar precisam armazenar em buffer ou descartar.
  - Spark Structured Streaming: o controle é por limite de taxa (rate limit), por exemplo `maxOffsetsPerTrigger` no conector Kafka, que limita o número de offsets processados por intervalo de gatilho.
  - Em sistemas de mensageria, o sinal equivalente é o atraso do consumidor (consumer lag) crescendo.
- Opções quando o consumidor não acompanha: reduzir o ritmo (rate limit), armazenar em buffer com limite, descartar (com consciência da perda), escalar consumidores (mais paralelismo) ou otimizar o operador gargalo.
- Diagnóstico: encontrar o primeiro operador "ocupado" a jusante dos que estão sob backpressure; gargalo costuma ser o sink (banco, API externa) ou uma etapa com skew.
- Relação com data skew: uma partição quente pode causar backpressure localizado e fazer o job inteiro atrasar. Esse é o fio que une os dois últimos tópicos.
- Sem Kafka: o conceito pode ser mostrado com uma fila limitada em Python (produtor rápido, consumidor lento, fila bloqueando o produtor).
- Demonstração sugerida: produtor e consumidor em Python com `queue.Queue(maxsize=N)`; comparar com fila ilimitada, mostrando o crescimento de memória.

## 8. Como os seis termos se conectam (síntese)

- Tabela-resumo para o vídeo (uma linha por termo): o que é, sintoma de que está faltando, ferramenta ou técnica principal.
- Mostrar as ligações:
  - Dry run reduz o risco do backfill.
  - Idempotência torna o backfill e o retry seguros.
  - Schema drift pode quebrar o backfill de dados antigos (esquemas históricos diferentes).
  - Skew causa lentidão e, em streaming, backpressure.
- Ordem de prioridade prática para quem está começando: idempotência primeiro, depois dry run e backfill, depois contrato de esquema, depois tuning de performance (skew e backpressure).
- Checklist final de produção (uma lista curta): reexecutável? testável sem efeito colateral? reprocessável por período? tolerante a mudança de esquema? sabe-se distribuir carga? sabe-se desacelerar?

## 9. Encerramento e chamada para ação

- Recapitular os seis termos em uma frase cada.
- Convidar a comentar qual termo já causou incidente e qual outro termo deveria entrar numa parte 2 (candidatos: data lineage, late-arriving data, watermark, exactly-once, compaction e small files, CDC).
- Indicar o laboratório para download (repositório com os exemplos de idempotência, backfill, schema drift e skew) e o próximo vídeo da série (ligação com a série de ingestão full, incremental e CDC).
- Chamada padrão: inscrever-se, comentar, compartilhar.

---

## Sugestão de elementos visuais

- Tela de abertura com os seis cartões da imagem original, revelados conforme cada tópico.
- Diagrama do ciclo "falha, retry, reexecução" com e sem idempotência.
- Linha do tempo de backfill (execuções passadas sendo criadas).
- Gráfico de barras de tamanho por partição, com uma partição muito maior (skew), antes e depois do salting.
- Diagrama de fila com produtor, buffer e consumidor, mostrando o sinal de backpressure voltando.
- Captura da Spark UI e da tela de backpressure do Flink (apenas as páginas oficiais como referência).

## Pontos de atenção para a gravação

- Dry run não tem definição única entre ferramentas; deixar claro que o significado muda (validação, estimativa de custo, listagem de datas).
- Não afirmar que o dbt tem dry run completo; a flag `--empty` é uma validação com zero linhas.
- Para backpressure, deixar claro que Spark Structured Streaming usa limitação de taxa na leitura (como `maxOffsetsPerTrigger`) e que Flink tem backpressure nativo propagado entre operadores; são abordagens diferentes.
- As configurações padrão do Spark (fator 5 e 256 MB) e as telas citadas podem mudar entre versões; conferir na versão usada na gravação.
- Itens de blogs e sites de terceiros abaixo são complementares; a base dos fatos técnicos são as documentações oficiais.

---

## Bibliografia e sites recomendados

### Livros
- Reis, Joe; Housley, Matt. Fundamentals of Data Engineering. O'Reilly, 2022. Visão geral do ciclo de vida de engenharia de dados (ingestão, orquestração, transformação, armazenamento, governança). https://www.oreilly.com/library/view/fundamentals-of-data/9781098108298/
- Kleppmann, Martin. Designing Data-Intensive Applications. O'Reilly, 2017 (1ª edição). Base teórica para idempotência, entrega at-least-once e processamento de streams. https://www.oreilly.com/library/view/designing-data-intensive-applications/9781491903063/
- Kleppmann, Martin; Riccomini, Chris. Designing Data-Intensive Applications, 2ª edição. O'Reilly, fevereiro de 2026. https://www.oreilly.com/library/view/designing-data-intensive/9781098119058/
- Artigo: Kleppmann, M.; Beresford, A. R.; Svingen, B. Online Event Processing (CACM). Consistência com eventos e idempotência. https://martin.kleppmann.com/papers/olep-cacm.pdf

### Documentação oficial por tópico

Dry run
- BigQuery, Estimar e validar consultas com dry run: https://docs.cloud.google.com/bigquery/docs/dry-run-queries
- dbt, Flag `--empty` (otimizar desenvolvimento): https://docs.getdbt.com/docs/build/empty-flag
- Discussão no dbt-core sobre dry run: https://github.com/dbt-labs/dbt-core/discussions/4456

Idempotência
- Apache Airflow, Best Practices: https://airflow.apache.org/docs/apache-airflow/3.3.2/best-practices.html
- Astronomer, DAG writing best practices (seção de idempotência): https://www.astronomer.io/docs/learn/dag-best-practices
- Databricks, `foreachBatch` para escritas idempotentes e MERGE: https://docs.databricks.com/aws/en/structured-streaming/foreach

Backfill
- Apache Airflow, Backfill: https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/backfill.html

Schema drift
- Microsoft Learn, Schema drift in mapping data flow (Azure Data Factory): https://learn.microsoft.com/azure/data-factory/concepts-data-flow-schema-drift
- Databricks, Schema enforcement: https://docs.databricks.com/aws/en/tables/schema-enforcement
- Databricks, Update table schemas with schema evolution: https://docs.databricks.com/aws/en/tables/update-schema
- Delta Lake, Schema enforcement (blog oficial): https://delta.io/blog/2022-11-16-delta-lake-schema-enforcement/
- Microsoft Fabric, Schema evolution for Delta tables: https://learn.microsoft.com/en-us/fabric/data-engineering/delta-lake-schema-evolution

Data skew
- Apache Spark, Performance Tuning (AQE e skew join): https://spark.apache.org/docs/latest/sql-performance-tuning.html
- Databricks, Adaptive query execution: https://docs.databricks.com/aws/en/optimizations/aqe
- Complementar (salting): https://hackernoon.com/how-to-fix-data-skew-in-apache-spark-with-the-salting-technique

Backpressure
- Apache Flink, Monitoring Back Pressure: https://nightlies.apache.org/flink/flink-docs-stable/docs/ops/monitoring/back_pressure/
- Apache Flink, Network Stack Vol. 2 (métricas e backpressure): https://flink.apache.org/2019/07/23/flink-network-stack-vol.-2-monitoring-metrics-and-that-backpressure-thing/
- Reactive Streams, especificação para a JVM: https://github.com/reactive-streams/reactive-streams-jvm
- Apache Spark, Structured Streaming + Kafka Integration Guide (opção `maxOffsetsPerTrigger`): https://spark.apache.org/docs/latest/streaming/structured-streaming-kafka-integration.html
- Complementar (consumer lag e backpressure em Kafka): https://algomaster.io/learn/kafka/consumer-lag-and-backpressure-tuning

### Referência rápida da imagem de origem
- Publicação "Você conhece estes termos da Engenharia de Dados?", de Fernando Amaral (LinkedIn), usada como ponto de partida do tema.

### Lacunas desta pesquisa
- Não foi confirmada em fonte primária a descrição de backpressure por consumer lag no Kafka (a referência listada é secundária); vale conferir na documentação oficial do Apache Kafka antes de gravar.
- Os exemplos de dry run em ferramentas de infraestrutura (plano antes de aplicar) foram citados como analogia e não foram verificados em documentação nesta pesquisa.
- O capítulo e a página exatos do livro de Kleppmann sobre idempotência dependem da edição usada; confirmar ao citar em tela.
