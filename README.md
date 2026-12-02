# Seis termos de Engenharia de Dados

Este repositório reúne laboratórios de demonstração inspirados no documento [Roteiro 6 termos de Engenharia de Dados](Roteiro%206%20termos%20de%20Engenharia%20de%20Dados.pdf). A proposta é sair de exemplos isolados e mostrar como seis conceitos ajudam a tornar pipelines mais seguros, adaptáveis e observáveis.

O roteiro organiza os termos em três blocos, cada um respondendo a uma pergunta prática:

| Bloco | Pergunta | Conceitos |
|---|---|---|
| 1. Executar com segurança | Posso executar, reexecutar e reprocessar sem medo? | Dry run, idempotência e backfill |
| 2. Os dados mudam | O que acontece quando a fonte muda sem avisar? | Schema drift |
| 3. Volume e fluxo | Por que o pipeline fica lento ou trava mesmo com recursos sobrando? | Data skew e backpressure |

## Bloco 1 — Executar com segurança

Este bloco apresenta três cuidados para evitar que uma execução ou reexecução produza resultados indesejados:

- **Dry run:** validar ou estimar o que seria feito antes de executar a operação. O significado exato varia conforme a ferramenta e não substitui testes de correção.
- **Idempotência:** executar a mesma operação uma ou várias vezes produz o mesmo resultado final. É importante em retries e reexecuções.
- **Backfill:** processar ou reprocessar dados de períodos passados, por exemplo após corrigir uma regra ou recuperar uma falha.

A ideia de demonstração do roteiro é comparar uma gravação que duplica linhas em uma reexecução com uma gravação controlada, e então aplicar essa segurança a um processamento de datas passadas.

## Bloco 2 — Schema drift

O [laboratório de schema drift](schema-drift-lab/README.md) explora o que ocorre quando o esquema de uma fonte muda sem que o consumidor tenha sido atualizado. Sobre dados públicos, o projeto simula:

- adição de coluna e rejeição da escrita pelo Iceberg;
- evolução explícita e aprovada do esquema;
- mudança de tipo, validação e quarentena de um registro incompatível;
- remoção e renomeação de campos obrigatórios.

A ingestão **Bronze** preserva o lote recebido; a **Silver** aplica um contrato de dados. O Airflow orquestra o fluxo, o SILO da PGSTY fornece armazenamento compatível com S3 e o PyIceberg acessa a tabela Iceberg. O catálogo SQL usa SQLite neste laboratório. A demonstração usa evolução de esquema do Iceberg, não a opção `mergeSchema` do Delta Lake.

A lógica local do Iceberg foi testada. Consulte o README do laboratório para a sequência de cenários, instruções e limitações da validação com Docker.

## Bloco 3 — Data skew e backpressure

O [laboratório de volume e fluxo](volume-fluxo-lab/README.md) reúne duas experiências:

- **Data skew:** cria uma chave artificialmente concentrada e compara um join no Spark antes e depois de salting. Há também um cenário separado com Adaptive Query Execution (AQE), cujo plano deve ser inspecionado para verificar se o tratamento de skew foi aplicado.
- **Backpressure:** compara uma fila Python ilimitada com uma fila limitada. Quando a fila limitada enche, o produtor bloqueia até o consumidor liberar espaço.

O Airflow coordena os experimentos, o SILO armazena os artefatos e uma tabela Iceberg registra métricas. O Spark roda localmente no contêiner; o exemplo da fila é uma analogia e não implementa Flink ou Kafka.

Consulte o README do laboratório para conhecer as experiências e as instruções de execução.

## Como os blocos se relacionam

- Um **dry run** pode reduzir o risco antes de um backfill.
- A **idempotência** ajuda a tornar retries e backfills seguros.
- Um **schema drift** pode afetar tanto a ingestão atual quanto o reprocessamento de dados históricos.
- Uma chave concentrada pode causar **data skew** e criar um gargalo que, em sistemas capazes de propagar pressão, contribui para **backpressure**.

Essas relações são pontos de partida para diagnóstico e projeto; uma lentidão, por exemplo, não é necessariamente causada por skew.

## Dados utilizados

Os laboratórios dos blocos 2 e 3 utilizam o conjunto público **Iris**, da UCI Machine Learning Repository:

> Fisher, R. (1936). *Iris* [Dataset]. UCI Machine Learning Repository. [DOI: 10.24432/C56C76](https://doi.org/10.24432/C56C76).

A [página do conjunto](https://archive.ics.uci.edu/dataset/53/iris) informa a licença **CC BY 4.0**. Uma cópia do arquivo original acompanha cada laboratório. As mudanças de esquema, os lotes, sensores e eventos adicionais são **simulados**; as repetições usadas para gerar carga não representam novas observações reais.

## Estrutura

```text
.
├── README.md
├── Roteiro 6 termos de Engenharia de Dados.pdf
├── schema-drift-lab/      # Bloco 2
└── volume-fluxo-lab/      # Bloco 3
```

## Primeiros passos

1. Leia o [roteiro original](Roteiro%206%20termos%20de%20Engenharia%20de%20Dados.pdf) ou escolha um dos laboratórios.
2. Consulte o README do laboratório escolhido para requisitos, versões, comandos, resultados esperados e status de testes:
   - [Bloco 2 — Schema drift](schema-drift-lab/README.md)
   - [Bloco 3 — Data skew e backpressure](volume-fluxo-lab/README.md)
3. Para as demonstrações com contêineres, inicie o Docker Desktop, confira o espaço disponível e execute os comandos **dentro da pasta do laboratório**. As versões diretas foram fixadas em cada projeto para facilitar a reprodução; consulte as datas de verificação em seus READMEs.

Os projetos são educacionais: usam credenciais locais de exemplo, SQLite e configurações simplificadas. Não devem ser expostos na rede nem usados diretamente em produção.
