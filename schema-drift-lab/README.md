# Laboratório: schema drift com Airflow, SILO e Iceberg

Projeto de demonstração do **bloco 2 — Os dados mudam** do PDF. A fonte é real; os lotes, a coluna nova e os erros são **simulados**. É um laboratório local, não uma arquitetura de produção.

## Objetivo e arquitetura

```text
Iris (UCI; cópia local de 150 plantas)
   └─ Airflow: DAG manual, um cenário por execução
      ├─ Bronze: CSV recebido, sem contrato de esquema ─────┐
      └─ detecção e contrato Silver                         │
         ├─ dados inválidos → quarentena (JSONL)            │
         └─ dados válidos → tabela Apache Iceberg ──────────┤
                        SILO: bucket S3, Parquet e metadados ┘
                        Catálogo SQL Iceberg: SQLite em volume separado
```

SILO, da PGSTY, é armazenamento de objetos compatível com S3, não é um catálogo Iceberg. O catálogo SQL registra a localização dos metadados Iceberg; não é um servidor REST. A tabela é acessada por **PyIceberg**, sem Spark, PostgreSQL, serviço cloud, Kafka ou instalação completa de Pigsty. Airflow orquestra; não detecta o drift sozinho. Os alertas desta demonstração são logs e falhas no Airflow, não notificações externas.

A opção `mergeSchema` sugerida no PDF é específica da API Delta/Spark e **não existe aqui**. O equivalente demonstrado é a evolução explícita `table.update_schema().add_column(...)` no Iceberg; o exemplo não implementa Delta Lake nem Azure Data Factory. A aplicação compara nomes/tipos, aplica regras mais rígidas e só permite a coluna previamente autorizada. Os tipos opcionais do Iceberg não substituem esse contrato de aplicação.

## Versões

Consultadas em **02/12/2026** nas fontes oficiais/PyPI:

| Componente | Versão fixada | Papel |
|---|---|---|
| Apache Airflow | 3.4.0, imagem Python 3.12 | Orquestração |
| PGSTY SILO | `RELEASE.2026-11-12T00-00-00Z` | Armazenamento S3 |
| PyIceberg | 0.12.0 | API Python do Apache Iceberg |
| PyArrow | 26.0.1 | CSV, memória, Parquet e acesso S3 |
| Boto3 | 1.44.18 | Bucket, Bronze e quarentena |
| SQLite | incluído no Python | Catálogo SQL e Airflow standalone |

As dependências diretas estão fixadas; transitivas e digests das imagens **não estão congelados**. Python 3.12 é o da imagem Airflow; os testes locais também foram executados com Python 3.13. São versões disponíveis na consulta, não uma promessa de que continuarão sendo as mais recentes.

## Dados, atribuição e alterações

Fisher, R. (1936). *Iris* [Dataset]. UCI Machine Learning Repository. DOI: [10.24432/C56C76](https://doi.org/10.24432/C56C76). [Página e licença CC BY 4.0](https://archive.ics.uci.edu/dataset/53/iris); [arquivo original](https://archive.ics.uci.edu/ml/machine-learning-databases/iris/iris.data). O arquivo `data/iris.data` é uma cópia local para execução sem download; SHA-256 `6f608b71a7317216319b4d27b4d9bc84e6abd734eda7872b71a458569e2656c0`. A cópia não possui cabeçalho; o projeto nomeia os campos, acrescenta IDs de linha e os divide em lotes **artificiais**, além de alterar campos para provocar drift. As medidas originais são em centímetros. A coluna `origem_coleta` e seu valor `simulada` não fazem parte do conjunto original. O ID é a posição no arquivo, não uma chave original da UCI.

## Execução com Docker Desktop

Requisitos: Docker Desktop **iniciado**, Docker Compose v2 e acesso à internet para construir a imagem. As portas locais 8080, 9000 e 9001 devem estar livres. No PowerShell, na pasta `schema-drift-lab`:

```powershell
docker compose up --build -d
docker compose logs -f airflow
```

Aguarde a mensagem `Airflow is ready`. Na primeira inicialização, o log mostra a senha gerada de `admin`. Se já existir, consulte o arquivo:

```powershell
docker compose exec airflow cat /opt/airflow/simple_auth_manager_passwords.json.generated
```

Acesse [Airflow](http://localhost:8080), entre como `admin`, habilite a DAG `schema_drift_iris` e use **Trigger DAG → configuração JSON**. Aguarde cada execução terminar antes da próxima. Na aba **Grid**, abra os logs de `ingestao_bronze` e `contrato_e_silver`.

O [console SILO](http://localhost:9001) usa `labadmin` / `lab-password-123`. Dentro do bucket `schema-drift-lab`, examine `bronze/`, `quarentena/` e `warehouse/silver/iris/`. O bucket é criado pela primeira tarefa. Esses dados de acesso, HTTP e SQLite são apenas para laboratório; portas estão vinculadas a `127.0.0.1`.

### Sequência para a apresentação

1. **Base**, deve terminar com sucesso e 50 linhas na Silver:
   ```json
   {"scenario":"base"}
   ```
2. **Coluna nova sem autorização**: Bronze preserva `origem_coleta`; o escritor Iceberg rejeita o append e a tarefa Silver falha. A tabela continua com 50 linhas:
   ```json
   {"scenario":"coluna_nova","approve":false}
   ```
3. **Evolução aprovada**: repita com `true`. A tarefa mostra novamente a rejeição, adiciona explicitamente o campo opcional e grava o lote. São 100 linhas: 50 antigas com `null` e 50 novas com `simulada`:
   ```json
   {"scenario":"coluna_nova","approve":true}
   ```
4. **Tipo incompatível**: um valor numérico vira `desconhecido`, de modo que o Arrow infere `string`. O append direto é recusado; a regra do laboratório converte os valores numéricos válidos, envia o registro 101 à quarentena e grava 49. Silver: **149** linhas:
   ```json
   {"scenario":"tipo"}
   ```
5. **Campo removido** ou **renomeado**: a detecção identifica a ausência de `species`; a tarefa falha, grava um aviso de lote na quarentena e não altera Silver:
   ```json
   {"scenario":"removida"}
   ```
   ```json
   {"scenario":"renomeada"}
   ```
6. Execute `tipo` novamente: a contagem continua 149. A escrita substitui o lote por filtro, para retries **sequenciais** no laboratório. Não há garantia para execução concorrente ou falha entre as etapas; a DAG limita execuções simultâneas a uma. O Bronze e a quarentena por cenário também são sobrescritos. Não use isso como implementação de produção.

A aprovação de `origem_coleta` já altera o esquema permanentemente: repetições posteriores não apresentarão novamente a primeira falha. Metadados, dados e estado do Airflow permanecem em volumes Docker ao parar os serviços; `docker compose down` para/remove os contêineres e a rede, mas **preserva os volumes**. Uma demonstração novamente limpa requer novos volumes isolados ou remoção intencional dos volumes deste projeto, que apagará seus dados.

## Inspeção rápida

Os logs imprimem esquema recebido, diferenças, mensagem de erro do Iceberg, esquema Iceberg com IDs, contagens, snapshots e amostra. Se o SILO ainda não estiver pronto na primeira execução, aguarde e tente novamente. Para inspecionar mais registros e os valores históricos da coluna adicionada:

```powershell
docker compose exec airflow python -c "from lab import catalog,TABLE; t=catalog().load_table(TABLE); rows=t.scan().to_arrow().to_pylist(); print('total=',len(rows)); print('null=',sum(r.get('origem_coleta') is None for r in rows)); print('schema=',t.schema()); print('snapshots=',t.inspect.snapshots().to_pylist())"
```

Para ver a quarentena do cenário `tipo`, abra o objeto `quarentena/tipo.jsonl` no console do SILO. O registro original do lote permanece em `bronze/tipo.csv`; não se substitui o inválido por `null` na Silver. No cenário estrutural, a quarentena guarda o motivo e o caminho do lote inteiro, não 50 registros individuais.

## Alternativa local e testes sem Docker

Python 3.11–3.14 compatível com os pacotes, sem Airflow nem SILO; SQLite e arquivos locais substituem S3. PowerShell, na pasta do projeto:

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
$env:PYTHONUTF8='1'
.\.venv\Scripts\python.exe -m unittest discover -s tests -v
.\.venv\Scripts\python.exe lab.py base
.\.venv\Scripts\python.exe lab.py coluna_nova
.\.venv\Scripts\python.exe lab.py coluna_nova --aprovar-coluna
.\.venv\Scripts\python.exe lab.py tipo
.\.venv\Scripts\python.exe lab.py removida
.\.venv\Scripts\python.exe lab.py renomeada
```

Falhas nos comandos `coluna_nova` sem aprovação, `removida` e `renomeada` são esperadas. A saída local fica em `.lab-state/`, não em SILO. Os testes usam diretório temporário separado. Não apontam para Docker e não testam o serviço S3, DAG ou imagem.

## Como contar a história no vídeo

- Gancho: o job funcionou na sexta; na segunda o produtor adicionou ou renomeou um campo sem avisar.
- Exibir CSV Bronze e esquema Iceberg antes/depois; comparar o erro de escrita com a aprovação deliberada.
- Mostrar os 50 nulos históricos e discutir o impacto nos consumidores existentes.
- Mostrar o texto incompatível, alerta, erro e o registro em quarentena; distinguir rejeição do escritor de normalização definida pela aplicação.
- Comparar `removida` e `renomeada`: um nome novo não prova que seja o mesmo significado; é preciso coordenação com o responsável pelo contrato.
- Explicar que mudança semântica, por exemplo centímetros passando a milímetros com o mesmo nome e tipo, **não é detectada automaticamente**. Documentação de unidades, dono, testes de qualidade e observabilidade reduzem o risco.
- Contrastar tolerância na Bronze e contrato na Silver. Schema registry, alertas reais, controles de acesso, auditoria, catálogo compartilhado, política de retenção e evolução coordenada são próximos passos, não recursos já implementados.

## Limitações e segurança

O projeto contém credenciais locais públicas; não exponha as portas na rede nem use os valores fora do laboratório. SQLite e Airflow standalone não são apropriados para produção. O catálogo deve ser mantido junto com o armazenamento: perder o volume do catálogo não é equivalente a apagar o bucket. Este exemplo não implementa governança, CI/CD, autenticação S3 granular, TLS, concorrência distribuída, schema registry, monitoramento ou transação atômica entre Bronze, quarentena e Silver. A inferência CSV serve à demonstração: em ingestões reais, inferência pode variar por amostragem ou motor.

## Referências técnicas

- [Airflow Quick Start](https://airflow.apache.org/docs/apache-airflow/stable/start.html) e [releases](https://airflow.apache.org/docs/apache-airflow/stable/release_notes.html).
- [SILO PGSTY](https://github.com/pgsty/silo) e [releases](https://github.com/pgsty/silo/releases).
- [PyIceberg: evolução de esquema e escrita](https://py.iceberg.apache.org/api/) e [catálogo SQL](https://py.iceberg.apache.org/configuration/).
- [PyPI PyIceberg](https://pypi.org/project/pyiceberg/), [PyArrow](https://pypi.org/project/pyarrow/) e [Boto3](https://pypi.org/project/boto3/).
- [Delta Lake releases](https://docs.delta.io/releases/) e [schema evolution no Delta](https://docs.databricks.com/aws/en/tables/update-schema) para comparação conceitual.
