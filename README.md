# FKS DataSync

Pipeline ETL automatizado para sincronização de dados entre Firebase Firestore e MySQL.

## 📋 Descrição

FKS DataSync é uma solução robusta de integração que sincroniza dados do Firebase Firestore para um banco de dados MySQL, permitindo análises SQL complexas, relatórios e backup de dados não-relacionais em formato relacional.

## ✨ Funcionalidades

- ✅ **Sincronização Incremental** - Sincroniza apenas documentos modificados desde a última execução
- ✅ **Processamento em Lotes** - Evita timeouts e controla uso de quota do Firestore
- ✅ **Retry Automático** - Recuperação inteligente de erros de quota e timeout
- ✅ **Logging Detalhado** - Rastreamento completo de todas as operações
- ✅ **Checkpoint System** - Registra última sincronização de cada coleção
- ✅ **Suporte a Subcoleções** - Processa coleções aninhadas (ex: pecas/logs)
- ✅ **Armazenamento JSON** - Preserva estrutura original dos documentos

## 🗂️ Coleções Sincronizadas

- `users` - Usuários do sistema
- `ordens` - Ordens de serviço
- `logs` - Logs de operações
- `preventive` - Manutenções preventivas
- `preventive_logs` - Logs de preventivas
- `checklists` - Checklists gerais
- `checklist_carretas` - Checklists de carretas
- `scannerLogs` - Logs de scanner
- `pedidosParalelos` - Pedidos paralelos
- `pecas` - Peças (inclui subcoleção `pecas_logs`)

## 🛠️ Requisitos

- Python 3.12+
- Firebase Admin SDK
- MySQL 5.7+ ou MariaDB 10.3+
- Conta Firebase com Firestore ativado
- Service Account JSON do Firebase

## 📦 Instalação

1. **Clone o repositório:**
```bash
git clone <seu-repositorio>
cd "Python integration"
```

2. **Instale as dependências:**
```bash
pip install firebase-admin mysql-connector-python python-dotenv
```

3. **Configure as credenciais do Firebase:**
   - Acesse [Firebase Console](https://console.firebase.google.com/)
   - Vá em **Configurações do Projeto** → **Contas de Serviço**
   - Clique em **Gerar nova chave privada**
   - Salve o arquivo como `service-account.json` na raiz do projeto

4. **Configure o arquivo `.env`:**
```env
FIREBASE_SERVICE_ACCOUNT_FILE=service-account.json

MYSQL_HOST=seu_host_mysql
MYSQL_PORT=3306
MYSQL_USER=seu_usuario
MYSQL_PASSWORD=sua_senha
MYSQL_DATABASE=seu_database
```

## 🚀 Uso

Execute o script de sincronização:

```bash
python main.py
```

### Execução Agendada

**Windows (Task Scheduler):**
```powershell
# Criar tarefa para executar diariamente às 02:00
schtasks /create /tn "FKS DataSync" /tr "python C:\caminho\para\main.py" /sc daily /st 02:00
```

**Linux/Mac (Cron):**
```bash
# Adicione ao crontab (executa diariamente às 02:00)
0 2 * * * cd /caminho/para/projeto && python main.py >> sync.log 2>&1
```

## 🗄️ Estrutura do Banco de Dados

### Tabela `firebase_raw`

Armazena todos os documentos do Firestore em formato JSON:

```sql
CREATE TABLE firebase_raw (
    collection_name VARCHAR(120) NOT NULL,
    doc_id VARCHAR(191) NOT NULL,
    parent_id VARCHAR(191) NULL,
    payload JSON NOT NULL,
    updated_at DATETIME NULL,
    synced_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (collection_name, doc_id)
);
```

### Tabela `etl_checkpoint`

Registra última sincronização de cada coleção:

```sql
CREATE TABLE etl_checkpoint (
    collection_name VARCHAR(120) PRIMARY KEY,
    last_sync DATETIME NULL
);
```

### Consultas de Exemplo

```sql
-- Listar todos os usuários
SELECT 
    doc_id,
    JSON_EXTRACT(payload, '$.name') as name,
    JSON_EXTRACT(payload, '$.email') as email,
    updated_at
FROM firebase_raw
WHERE collection_name = 'users';

-- Contar ordens por status
SELECT 
    JSON_EXTRACT(payload, '$.status') as status,
    COUNT(*) as total
FROM firebase_raw
WHERE collection_name = 'ordens'
GROUP BY status;

-- Verificar última sincronização
SELECT * FROM etl_checkpoint;
```

## ⚙️ Configurações Avançadas

### Ajustar Tamanho do Lote

No arquivo `main.py`, linha 186:

```python
col_docs = sync_collection_batch(db, cursor, conn, col, batch_size=100, delay_seconds=2)
```

- `batch_size`: Número de documentos por lote (padrão: 100)
- `delay_seconds`: Segundos entre lotes (padrão: 2)

### Processar Coleções Específicas

Edite a lista `COLLECTIONS` no início do arquivo:

```python
COLLECTIONS = [
    "users",
    "ordens",
    # "logs",  # Comentar para não sincronizar
]
```

## 🔧 Troubleshooting

### Erro: `Quota exceeded`

**Causa:** Limite de 50.000 leituras/dia do plano gratuito do Firebase.

**Soluções:**
- Aguardar até o próximo dia (quota reseta às 00:00 UTC)
- Ativar plano Blaze (pago) no Firebase Console
- Reduzir `batch_size` e aumentar `delay_seconds`
- Processar menos coleções por execução

### Erro: `Can't connect to MySQL server`

**Causa:** Servidor MySQL inacessível.

**Verificações:**
- Confirmar que MySQL está rodando
- Verificar host, porta e credenciais no `.env`
- Testar conexão: `mysql -h HOST -u USER -p`
- Verificar firewall/regras de segurança

### Erro: `Deadline Exceeded`

**Causa:** Timeout ao buscar coleções muito grandes.

**Solução:** O script já trata automaticamente, aguarda 10s e continua.

### Erro: `Lost connection to MySQL`

**Causa:** Conexão MySQL caiu durante processamento longo.

**Solução:** Script reconecta automaticamente na próxima execução.

## 📊 Monitoramento

Acompanhe os logs em tempo real:

```bash
python main.py 2>&1 | tee sync.log
```

Verificar progresso da última execução:

```sql
SELECT 
    collection_name,
    last_sync,
    TIMESTAMPDIFF(HOUR, last_sync, NOW()) as horas_desde_sync
FROM etl_checkpoint
ORDER BY last_sync DESC;
```

## 🔒 Segurança

- ⚠️ **Nunca commite** o arquivo `service-account.json`
- ⚠️ **Nunca commite** o arquivo `.env` com credenciais
- ✅ Adicione ao `.gitignore`:

```gitignore
.env
service-account.json
*.log
__pycache__/
*.pyc
```

## 📝 Licença

Este projeto é proprietário da FKS.

## 👤 Autor

**Kayque - FKS Project**

## 🆘 Suporte

Para problemas ou dúvidas, verifique:
1. Logs de execução
2. Seção de Troubleshooting deste README
3. Status do Firebase Console (quotas)
4. Conectividade com MySQL
