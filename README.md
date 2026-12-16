# ourcar-shop-orchestrator

Orquestração da SAGA de compra com Java 21, Spring Boot 3.5.16, DynamoDB e SQS. O domínio e as portas ficam em `saga/core`. O controller interno recebe eventos tipados, o presenter projeta o envelope v1 e a infraestrutura integra Spring, AWS SDK v2 e o agendamento. O serviço expõe as probes `/actuator/health/liveness` e `/actuator/health/readiness` na porta padrão 8083.

## Máquina de estados

1. `CreateOrderSaga` abre a SAGA em `STARTED` e publica `ReserveVehicle`. `VehicleReserved` congela o preço, grava o prazo, muda para `WAITING_PAYMENT` e publica `UpdateOrderStatus(RESERVED)` e `CreatePayment`.
2. A aprovação dentro do prazo abre `CONFIRMING_SALE`. Na mesma decisão são definidos os IDs de `ConfirmSale` e `CompleteOrder`. O primeiro é enfileirado imediatamente. A confirmação do Inventory libera o segundo, na mesma revisão e com `inventoryConfirmationMessageId`. A confirmação do Sales muda para `WAITING_PICKUP` e libera `SendEmail(READY_FOR_PICKUP)`. `OrderPickedUp` conclui a SAGA.
3. Indisponibilidade, recusa, expiração e desistência abrem `CANCELING`. Cada compensação exigida deve ser confirmada antes de `CANCELED` e de `SendEmail(ORDER_CANCELED)`. Na desistência de compra paga, a liberação com `releaseSoldUnit=true` espera o estorno ou a confirmação de ausência de cobrança, e o cancelamento do Sales é emitido após a liberação.
4. A desistência anterior à criação mantém o bloqueio e usa a criação tardia apenas para preencher o e-mail. Quando a reserva já havia sido solicitada, a compensação registra a liberação mesmo se a resposta da reserva estiver em trânsito. A aprovação tardia gera reconciliação via `CancelPayment(LATE_APPROVAL)`.

## Contratos e entrega

| Fila | Mensagens v1 |
| --- | --- |
| `orchestrator-command-queue`, entrada | `CreateOrderSaga`, `CancelOrderSaga`, `OrderPickedUp`, `VehicleReserved`, `VehicleUnavailable`, `PaymentApproved`, `PaymentFailed`, `SagaActionApplied` |
| `vehicle-inventory-command-queue` | `ReserveVehicle`, `ConfirmSale`, `ReleaseReservation` |
| `sales-command-queue` | `UpdateOrderStatus` com `RESERVED`, `CompleteOrder` com `WAITING_PICKUP`, `CancelOrder` |
| `payment-command-queue` | `CreatePayment`, `CancelPayment` |
| `notification-command-queue` | `SendEmail` para retirada e cancelamento. A Notification Lambda executa o envio SMTP e trata as retentativas sem bloquear a SAGA. |
| `orchestrator-command-queue`, evento interno | `PaymentFailed(PAYMENT_EXPIRED)` |

O adaptador valida produtor, versão, UUIDs, moeda e payload. As confirmações são associadas ao ID e à revisão do comando. `buyerEmail` é persistido e repassado em `CreatePayment` e `SendEmail`. Logs de falha registram identificadores e tipos de erro, sem o e-mail ou o conteúdo da mensagem.

A tabela usa a PK `sagaId`. Um `TransactWriteItems` grava a SAGA com condição de versão, o item de inbox `INBOX#<messageId>` e os itens de outbox `OUTBOX#<messageId>`. O consumidor confirma a entrada no SQS após esse commit ou após verificar a deduplicação. A outbox usa um lease condicional com duração de um minuto. A publicação reaproveita o mesmo corpo e ID após falhas, inclusive quando o envio anterior pode ter sido aceito pelo SQS.

## Persistência

A persistência segue a divisão entre `persistence.adapter`, `persistence.repository` e `persistence.mapper`. O `SagaPersistenceAdapter` implementa os gateways do domínio e converte o estado e os comandos para o contrato Java `SagaRepository`. O `DynamoSagaRepository` concentra o SDK, as consultas, a transação condicional e os leases. Para trocar o banco, implemente o contrato do repositório e ajuste o bean de configuração. O novo repositório precisa manter a atomicidade entre estado, inbox e outbox, além da comparação de versão e dos leases.

## Expiração e TTL

Ao criar o pagamento, a transação grava o prazo no estado ativo e cria o item `EXPIRY#<sagaId>` com `expiresAt` em segundos Unix. O agendador consulta o índice existente `status-paymentDeadline-index`, carrega a SAGA com leitura consistente e grava por comparação de versão um único `PaymentFailed(PAYMENT_EXPIRED)` na outbox. A deleção física do temporizador pode ocorrer antes ou depois, pois a decisão usa o prazo do estado ativo.

A mesma GSI indexa a disponibilidade dos itens de outbox usando `status=OUTBOX`. O atributo `paymentDeadline` do índice usa UTC com precisão fixa. O TTL mantém os temporizadores, a inbox e os estados terminais pelo prazo aplicável. SAGAs ativas e envios ainda pendentes permanecem disponíveis para processamento.

## Perfis e execução

| Variável | Finalidade |
| --- | --- |
| `SPRING_PROFILES_ACTIVE` | `prod` para DynamoDB e SQS. O padrão é `local`. |
| `AWS_REGION` | Região da tabela e das filas |
| `SAGA_STATE_TABLE_NAME` | Padrão `ourcar-shop-saga-state` |
| `ORCHESTRATOR_COMMAND_QUEUE_URL` | Fila de entrada e envio de expiração |
| `INVENTORY_COMMAND_QUEUE_URL`, `SALES_COMMAND_QUEUE_URL` | Filas de estoque e vendas |
| `PAYMENT_COMMAND_QUEUE_URL`, `NOTIFICATION_COMMAND_QUEUE_URL` | Filas de pagamento e notificações |
| `SAGA_PAYMENT_TIMEOUT` | Prazo de pagamento, padrão `PT30M` |
| `SAGA_EXPIRY_POLL` | Intervalo do agendador de expiração, padrão `PT15S` |
| `SAGA_OUTBOX_POLL` | Intervalo do publicador, padrão `PT1S` |
| `SAGA_RETENTION` | Retenção de deduplicação e estados terminais, padrão `P30D` |
| `SERVER_PORT` | Porta do Actuator, padrão `8083` |

Em produção, vincule a role IRSA do orquestrador à ServiceAccount. Use a tabela com TTL em `expiresAt` e o índice `status-paymentDeadline-index` previstos na infraestrutura.

```powershell
mvn spring-boot:run
mvn -B test
mvn -B -Pintegration clean verify
```

O perfil local usa armazenamento em memória e inicia sem clientes AWS. Os testes padrão dispensam Docker e AWS. O perfil de integração usa DynamoDB Local em Testcontainers e exercita transações condicionais, consulta de prazos, deduplicação e leases de publicação.

## Cobertura e SonarQube Cloud

Com Java 21, Maven e Docker, execute `mvn -B -Pintegration clean verify`. O JaCoCo reúne os testes unitários e o `DynamoSagaIT`. Abra `target/site/jacoco/index.html` para consultar a cobertura. O scanner importa `target/site/jacoco/jacoco.xml`.

1. No [Orchestrator do SonarQube Cloud](https://sonarcloud.io/dashboard?id=afarms_ourcar-shop-orchestrator), abra **Administration → Analysis Method** e desative **Automatic Analysis**.
2. Use um token pessoal com permissão de análise do projeto. Salve-o como `SONAR_TOKEN` nos [segredos do repositório](https://github.com/afarms/ourcar-shop-orchestrator/settings/secrets/actions). O CI roda fora do ambiente `prod`.
3. Abra um PR interno para `main`. Confira o artefato `jacoco-orchestrator`, a importação do XML e o Quality Gate no [CI](.github/workflows/ci.yml). PRs de forks e do Dependabot executam apenas os testes e a cobertura.
4. Após o merge, confira **Measures → Coverage** na `main`. Compare **Overall Code** e **New Code**. A referência da branch pode incluir alterações anteriores ao PR.

## Publicação

Cada push na `main` inicia o [CI/CD](.github/workflows/cd.yml). O job `verify` executa o CI para o commit integrado. Testes com falha, token ausente, reprovação do Quality Gate ou espera superior a 300 segundos pelo Sonar bloqueiam `publish`.

O estágio Docker `verified` usa o JAR validado na mesma execução. Se a tag imutável do commit já existir no ECR, o CD reutiliza a imagem. O build local com `docker build .` continua compilando a partir do código-fonte.

Para analisar a `main` sem publicar, execute `ci.yml` manualmente. A execução manual de `cd.yml` valida antes de publicar no ECR. Desmarque `deploy_to_eks` para pular a atualização do EKS.
