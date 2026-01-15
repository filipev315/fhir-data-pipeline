# 🔄 FHIR Data Pipeline Template

[![Python](https://img.shields.io/badge/Python-3.9+-blue.svg)](https://python.org)
[![PySpark](https://img.shields.io/badge/PySpark-3.5+-orange.svg)](https://spark.apache.org/)
[![License](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)
[![FHIR](https://img.shields.io/badge/FHIR-R4-orange.svg)](https://hl7.org/fhir/R4/)

**Pipeline de dados modular para transformar dados legados em recursos FHIR R4 usando PySpark.**

Desenvolvido por **Filipe Valentino** | [Carbon Healthtech](https://github.com/filipevalentino)

---

## 📋 Descrição

O FHIR Data Pipeline Template é um framework modular para construção de pipelines de dados que transformam dados de sistemas legados (bancos de dados, CSV, APIs) em recursos FHIR R4 prontos para envio à RNDS ou outros sistemas FHIR.

### ✨ Funcionalidades

- ✅ Arquitetura modular e extensível
- ✅ Conectores para PostgreSQL, Oracle, MySQL, SQL Server e CSV
- ✅ Transformadores para recursos FHIR principais (Patient, Observation, DiagnosticReport, etc.)
- ✅ Validação FHIR integrada contra perfis BR Core
- ✅ Processamento distribuído com Apache Spark
- ✅ Suporte a Delta Lake para armazenamento
- ✅ Dados sintéticos para testes
- ✅ Documentação arquitetural completa
- ✅ Configuração via YAML
- ✅ CLI para execução de pipelines

---

## 🏗️ Arquitetura

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                           FHIR Data Pipeline                                 │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                              │
│  ┌──────────────┐    ┌──────────────┐    ┌──────────────┐    ┌───────────┐ │
│  │   Sources    │───>│ Transformers │───>│  Validators  │───>│  Outputs  │ │
│  └──────────────┘    └──────────────┘    └──────────────┘    └───────────┘ │
│         │                   │                   │                   │       │
│  ┌──────┴──────┐    ┌──────┴──────┐    ┌──────┴──────┐    ┌───────┴─────┐ │
│  │ PostgreSQL  │    │   Patient   │    │  BR Core    │    │  FHIR JSON  │ │
│  │   Oracle    │    │ Observation │    │  Profiles   │    │  Delta Lake │ │
│  │    CSV      │    │ Diagnostic  │    │  Validator  │    │    RNDS     │ │
│  │   MySQL     │    │   Report    │    │             │    │             │ │
│  └─────────────┘    └─────────────┘    └─────────────┘    └─────────────┘ │
│                                                                              │
│                         ┌─────────────────────┐                             │
│                         │    Apache Spark     │                             │
│                         │   (Processamento)   │                             │
│                         └─────────────────────┘                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

---

## 🚀 Quick Start

### 1. Clone o repositório

```bash
git clone https://github.com/filipevalentino/fhir-data-pipeline.git
cd fhir-data-pipeline
```

### 2. Configure o ambiente

```bash
# Crie o ambiente virtual
python -m venv venv
source venv/bin/activate

# Instale as dependências
pip install -e .
```

### 3. Configure o pipeline

```bash
# Copie o arquivo de configuração de exemplo
cp examples/configs/pipeline_example.yaml config.yaml

# Edite conforme necessário
nano config.yaml
```

### 4. Execute o pipeline

```bash
# Via CLI
fhir-pipeline run --config config.yaml

# Via código Python
python -m fhir_pipeline.main --config config.yaml
```

---

## ⚙️ Configuração

### Arquivo de Configuração YAML

```yaml
# config.yaml
pipeline:
  name: "rel-pipeline"
  description: "Pipeline para transformar dados de exames em FHIR REL"

# Fonte de dados
source:
  type: postgresql
  connection:
    host: localhost
    port: 5432
    database: legacy_db
    user: ${DB_USER}
    password: ${DB_PASSWORD}
  query: |
    SELECT 
      p.cpf,
      p.nome,
      p.dt_nascimento,
      e.cd_exame,
      e.nm_exame,
      e.resultado,
      e.unidade,
      e.dt_coleta
    FROM pacientes p
    JOIN exames e ON p.id = e.id_paciente
    WHERE e.dt_coleta >= '2024-01-01'

# Transformações
transformers:
  - type: patient
    mapping:
      cpf: cpf
      name: nome
      birthDate: dt_nascimento
  
  - type: observation
    mapping:
      code: cd_exame
      display: nm_exame
      value: resultado
      unit: unidade
      effectiveDateTime: dt_coleta

# Validação
validation:
  enabled: true
  profiles:
    - BRIndividuo
    - BRDiagnosticoLaboratorioClinico
  strict_mode: false

# Saída
output:
  type: fhir_json
  path: ./output/bundles
  bundle_type: REL
  batch_size: 100
```

---

## 📊 Conectores Disponíveis

### PostgreSQL

```yaml
source:
  type: postgresql
  connection:
    host: localhost
    port: 5432
    database: mydb
    user: ${DB_USER}
    password: ${DB_PASSWORD}
```

### Oracle

```yaml
source:
  type: oracle
  connection:
    host: localhost
    port: 1521
    service_name: ORCL
    user: ${DB_USER}
    password: ${DB_PASSWORD}
```

### MySQL

```yaml
source:
  type: mysql
  connection:
    host: localhost
    port: 3306
    database: mydb
    user: ${DB_USER}
    password: ${DB_PASSWORD}
```

### CSV

```yaml
source:
  type: csv
  path: ./data/exames.csv
  options:
    delimiter: ";"
    header: true
    encoding: utf-8
```

---

## 🔄 Transformadores

### Patient (BRIndividuo)

```python
from fhir_pipeline.transformers import PatientTransformer

transformer = PatientTransformer(
    mapping={
        "cpf": "cpf_column",
        "cns": "cns_column",
        "name": "nome_column",
        "birthDate": "dt_nasc_column",
        "gender": "sexo_column",
    }
)

# Transforma um DataFrame Spark
fhir_df = transformer.transform(source_df)
```

### Observation (BRDiagnosticoLaboratorioClinico)

```python
from fhir_pipeline.transformers import ObservationTransformer

transformer = ObservationTransformer(
    mapping={
        "code": "cd_exame",
        "display": "nm_exame",
        "value": "resultado",
        "unit": "unidade",
        "effectiveDateTime": "dt_coleta",
    },
    code_system="http://loinc.org"
)
```

### DiagnosticReport

```python
from fhir_pipeline.transformers import DiagnosticReportTransformer

transformer = DiagnosticReportTransformer(
    mapping={
        "status": "status_laudo",
        "code": "cd_tipo_exame",
        "issued": "dt_emissao",
    }
)
```

---

## 📖 Uso Programático

### Pipeline Completo

```python
from fhir_pipeline import Pipeline, PipelineConfig
from fhir_pipeline.connectors import PostgreSQLConnector
from fhir_pipeline.transformers import PatientTransformer, ObservationTransformer
from fhir_pipeline.validators import FHIRValidator
from fhir_pipeline.outputs import FHIRJsonOutput

# Configuração
config = PipelineConfig.from_yaml("config.yaml")

# Cria o pipeline
pipeline = Pipeline(config)

# Ou construa manualmente
pipeline = Pipeline()
pipeline.set_source(PostgreSQLConnector(connection_config))
pipeline.add_transformer(PatientTransformer(patient_mapping))
pipeline.add_transformer(ObservationTransformer(obs_mapping))
pipeline.set_validator(FHIRValidator(profiles=["BRIndividuo"]))
pipeline.set_output(FHIRJsonOutput("./output"))

# Executa
result = pipeline.run()

print(f"Processados: {result.total_records}")
print(f"Válidos: {result.valid_records}")
print(f"Erros: {result.error_records}")
```

### Usando Spark Session

```python
from pyspark.sql import SparkSession
from fhir_pipeline import Pipeline

# Cria ou obtém SparkSession
spark = SparkSession.builder \
    .appName("FHIR Pipeline") \
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
    .getOrCreate()

# Usa o Spark existente
pipeline = Pipeline(spark_session=spark)
```

---

## 🐳 Docker

### Build da imagem

```bash
docker build -t fhir-pipeline .
```

### Executar pipeline

```bash
docker run -v $(pwd)/config.yaml:/app/config.yaml \
           -v $(pwd)/output:/app/output \
           fhir-pipeline run --config /app/config.yaml
```

### Docker Compose (com Spark cluster)

```bash
docker-compose up -d
```

---

## 📁 Estrutura do Projeto

```
fhir-data-pipeline/
├── src/
│   └── fhir_pipeline/
│       ├── __init__.py
│       ├── pipeline.py         # Pipeline principal
│       ├── config.py           # Configuração
│       ├── cli.py              # Interface CLI
│       ├── connectors/         # Conectores de dados
│       │   ├── __init__.py
│       │   ├── base.py
│       │   ├── postgresql.py
│       │   ├── oracle.py
│       │   ├── mysql.py
│       │   └── csv.py
│       ├── transformers/       # Transformadores FHIR
│       │   ├── __init__.py
│       │   ├── base.py
│       │   ├── patient.py
│       │   ├── observation.py
│       │   ├── diagnostic_report.py
│       │   └── organization.py
│       ├── validators/         # Validadores
│       │   ├── __init__.py
│       │   └── fhir_validator.py
│       └── outputs/            # Saídas
│           ├── __init__.py
│           ├── fhir_json.py
│           └── delta_lake.py
├── examples/
│   ├── data/                   # Dados sintéticos
│   │   ├── patients.csv
│   │   └── observations.csv
│   └── configs/                # Exemplos de configuração
│       ├── pipeline_rel.yaml
│       └── pipeline_rab.yaml
├── tests/
│   ├── test_connectors.py
│   ├── test_transformers.py
│   └── test_pipeline.py
├── docs/
│   ├── architecture.md
│   ├── connectors.md
│   └── transformers.md
├── docker/
│   └── Dockerfile
├── docker-compose.yml
├── pyproject.toml
├── README.md
└── LICENSE
```

---

## 🧪 Testes

```bash
# Executar todos os testes
pytest

# Executar com cobertura
pytest --cov=fhir_pipeline

# Executar testes específicos
pytest tests/test_transformers.py -v
```

---

## 📈 Performance

O pipeline é otimizado para grandes volumes de dados:

| Volume | Tempo | Recursos |
|--------|-------|----------|
| 10K registros | ~10s | 1 executor |
| 100K registros | ~45s | 2 executors |
| 1M registros | ~5min | 4 executors |
| 10M registros | ~30min | 8 executors |

### Dicas de Otimização

1. **Particionamento**: Configure o número adequado de partições
2. **Caching**: Use `cache()` para DataFrames reutilizados
3. **Broadcast**: Use broadcast para tabelas pequenas de lookup
4. **Batch Size**: Ajuste o tamanho dos batches de saída

---

## 🤝 Contribuindo

Contribuições são bem-vindas! Por favor, leia o [CONTRIBUTING.md](CONTRIBUTING.md).

---

## 📄 Licença

Este projeto está licenciado sob a Licença MIT - veja o arquivo [LICENSE](LICENSE) para detalhes.

---

## 👨‍💻 Autor

**Filipe Valentino**

- GitHub: [@filipevalentino](https://github.com/filipevalentino)
- LinkedIn: [Filipe Valentino](https://linkedin.com/in/filipevalentino)
- Email: contato@carbonhealthtech.com

---

## 🏢 Carbon Healthtech

Este projeto é mantido pela [Carbon Healthtech](https://carbonhealthtech.com), especializada em soluções de interoperabilidade para saúde no Brasil.

---

## ⭐ Gostou do projeto?

Deixe uma estrela ⭐ no repositório!
