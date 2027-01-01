# Changelog

Todas as mudanças notáveis deste projeto serão documentadas neste arquivo.

O formato segue [Keep a Changelog](https://keepachangelog.com/pt-BR/1.1.0/),
e este projeto adere ao [Semantic Versioning](https://semver.org/lang/pt-BR/).

## [0.33.1] - 2027-01-01

### Corrigido

- **Os limites de `decimal(p,s)` em colunas já numéricas passam a ser exatos.** A faixa era conferida em `float`:
  - um inteiro ou `Decimal` que cabe, perto do limite, virava nulo (`999999999999999999` em `decimal(18,0)`); agora converte;
  - um `Decimal` com mais casas do que o tipo, e dígitos demais para o `float`, era arredondado sem aviso; agora vira nulo e conta em `cast_nulls`, como os demais arredondamentos;
  - um `float` como `1e37`, que é menor que 10^37, era recusado em `decimal(37,0)`; agora converte.

  Parquet já gravado não muda sozinho. No primeiro caso o nulo ficou contado em `cast_nulls` no rodapé; no segundo, não.

- **Alvo `int32`/`int64` não muda mais o valor de um `Decimal`.** Com dígitos demais para o `float`, a fração sumia sem aviso (`1152921504606846977.5` virava `1152921504606846977`, `2.00000000000000000001` virava `2`); agora vira nulo e conta em `cast_nulls`. Em versões antigas do Polars (1.37), a mesma comparação também anulava inteiros exatos vindos de um `Decimal` com muitas casas; agora convertem. Um Parquet já gravado com o valor truncado não traz essa contagem no rodapé.

## [0.33.0] - 2027-01-01

### Alterado

- **`lake_tipos`, `schema`, `lake_audit`, `lake_build` e `lake_escrita_polars` foram divididos em módulos menores** (`lake_tipos_*`, `schema_*`, `lake_audit_*`, `lake_build_*` e `lake_escrita_polars_largo`), sem mudança de comportamento. Tudo o que era importável dos cinco módulos continua sendo, e é o mesmo objeto; classes e funções mantêm o `__module__` antigo, e os nomes de logger não mudam. Substituir um nome no módulo antigo (`monkeypatch.setattr`, `mock.patch`) é repassado às partes que o usam, como já acontecia em `lake`. **O remendo perde efeito em parte** quando cria um nome que o módulo não tinha (por exemplo, trocar um nome embutido como `open` com `create=True`) ou escreve direto em `vars(módulo)`: nesses casos só o código que ficou no módulo antigo vê a troca.

### Corrigido

- **Número que estoura o `decimal(p,s)` ao arredondar vira falha, e não derruba a conversão.** Numa coluna já numérica (`float`), um valor dentro da faixa mas que arredonda para fora dela (`99999999.999` em `decimal(10,2)`) dava `TiposError` para o arquivo inteiro, qualquer que fosse o `max_invalid_frac`. Agora ele vira nulo e conta em `cast_nulls`, sujeito ao limite como as demais falhas. Nenhum valor que já convertia muda.
- **Função que cita `lake` volta a ir por `cloudpickle`.** `cloudpickle.dumps` de uma função do `__main__` que usasse o módulo `lake` falhava com `cannot pickle 'module' object`; o módulo agora vai por referência, como qualquer outro.
- **Fonte reconvertida com Parquets do mesmo tamanho ganha `_build.json` novo.** O `lake_build` dava a fonte como inalterada quando os tamanhos eram os do manifesto atual, mesmo depois de converter arquivos de novo; quem publica só o que mudou ficava com Parquets novos sem manifesto. O manifesto só é mantido quando nada foi convertido.

## [0.32.0] - 2027-01-01

### Alterado

- `SpecLakeConverter` e `convert_with_specs` só leem, para cada dataset, a pasta dele (`<entrada>/<dataset_id>`). Antes, sem a pasta, varriam a entrada inteira e atribuíam ao dataset arquivos de pastas alheias. **Quem passava os arquivos soltos na raiz da entrada precisa movê-los para a pasta do dataset.** Se nada for convertido por isso, um aviso diz onde eles devem ficar.

### Adicionado

- Em `quantilica.analytics.lake_comum`, o que os conversores repetiam:
  - `membros_csv`, `membro_em_utf8` e `transcodificar_para_utf8`: o CSV de um ZIP (ou solto) em UTF-8, em blocos; aceitam uma lista de codificações tentadas na ordem. No cp1252, os bytes indefinidos viram o controle C1 (tratador `C1_ERRORS`, registrado uma vez).
  - `sanear_nomes_de_colunas` e `corrigir_nome_invalido`: nomes de coluna válidos e únicos, com a regra da fonte como parâmetro; `MAX_COLUMN_NAME`.
  - `nome_simples`: cabeçalho sem acento, em minúsculas e com `_`, para reconhecer colunas.

## [0.31.0] - 2027-01-01

### Adicionado

- **`dominios_por_epoca` no contrato de colunas**, para o código que muda de sentido com o tempo: lista de `{dominio, desde, ate}` no lugar de `dominio`. `desde`/`ate` são `"AAAA"` ou `"AAAA-MM"`, valem as duas pontas e uma delas pode faltar; as entradas vêm em ordem cronológica e sem sobreposição; período fora delas não tem tabela. Não convive com `dominio` nem `dominios_agrupamento`; `dominio_posicao`/`dominio_tamanho` valem com ela. Documentação, **fora do `sha256`**. Classe `contrato_dominio.Epoca`. **Compatibilidade:** contrato antigo continua válido; um `quantilica-analytics` anterior recusa o contrato que usa a chave (`ContratoInvalido`, "chaves desconhecidas"), então quem a declara precisa exigir a versão que a traz.

### Descontinuado

- **`SmartReader` e `EraSchemaResolver` emitem `DeprecationWarning` ao serem instanciados** (importar não avisa) e serão removidos na próxima versão MAJOR. Ninguém no ecossistema os usa. No lugar de `SmartReader`, `read_csv_resilient`/`read_brazilian_csv` para CSV e o Polars para os outros formatos; no de `EraSchemaResolver`, o contrato tipado (`DataContract.from_toml`) com os nomes de cada era em `nome_na_fonte` e `lake_tipos.conform_polars`, que renomeia e converte (a coluna que a era não traz vem em `missing`, não como coluna nula). Os dois saem da documentação pública.

## [0.30.0] - 2026-12-31

### Adicionado

- **Faixa plausível de data no contrato: `data_minima` e `data_maxima`, só em coluna `date`/`timestamp`/`timestamp_utc`.** Data ISO (`"1900-01-01"`; a data nativa do TOML também vale); a `data_maxima` aceita ainda `"geracao"`, a data de geração do arquivo, que o conversor informa com `DataContract.com_geracao(data)` (sem ela, ou com `com_geracao(None)`, não há limite superior; o `sha256` do contrato com `com_geracao` é o do contrato original). Um valor convertido fora de `[data_minima, data_maxima]` (as duas pontas valem, comparação por dia) vira nulo e conta em `cast_nulls`/`cast_report` como o que não converte, nos dois escritores (`write_duckdb`, `write_polars`), em `conform_polars` e na conversão direta de coluna que já chega tipada; a mensagem de recusa passa a dizer "não convertem ou ficam fora da faixa [min, max]". **As duas chaves entram no `sha256`** (só nas colunas que as declaram: o hash dos contratos que não as usam não muda; conferido em 588 contratos dos fetchers). Validação em português: `data_minima` <= `data_maxima`, data ISO válida, só em coluna temporal.
- **Chaves de documentação do contrato, fora do `sha256`:** `dominio` (`"<dataset>/<tabela>"`), `dominio_posicao` e `dominio_tamanho` (inteiros >= 1; exigem `dominio`), `dominios_agrupamento` (lista de `"<dataset>/<tabela>"`), `derivada` (bool; `true` exige `derivada_de`) e `derivada_de` (lista de nomes de coluna ou campo da fonte). Lidas, validadas e regravadas por `to_toml`; mudá-las não reconverte o dataset.
- **Formatos de data:** `aammdd` (seis dígitos, `240131`) e `aamm` (competência de quatro dígitos, `2401`, dia 1), ambos com ano de dois dígitos e **`pivo_ano` obrigatório** (o ano abaixo do pivô é 20aa, a partir dele 19aa; não há pivô padrão para eles: o século é decisão do contrato); `ddmaaaa` (sete dígitos, dia de dois e mês sem o zero, `1092014` é 10/09/2014; o par de `dmmaaaa`, que perde o zero do dia); `mdy` (mês/dia/ano, `9/21/2014`). `dmy` já aceitava dia e mês sem zero (`1/9/2014`) e `dmy2`, o `dd/mm/aa`. Os formatos de ano de dois dígitos também seguem a regra do pivô na coluna que os lista. Numa lista de formatos a faixa vale por formato: o texto que um formato lê fora da faixa ainda é tentado pelo seguinte.

### Documentado

- `max_invalid_frac = 1.0` nunca recusa arquivo por valor que não converte (as falhas nunca passam dos valores tentados), nem com a coluna 100% inválida nem com `obrigatoria = true`: `obrigatoria` só exige que a coluna exista na fonte. Fixado em teste.

### Corrigido

- **`.7z` e `.rar` abrem no Windows.** A listagem do 7-Zip vem lá com `\r\n` e `\` nos caminhos, e a conversão respondia "contains no data files" para qualquer pacote. A listagem agora é pedida em UTF-8 e lida com os caminhos em `/`, como nos outros sistemas, onde nada muda.
- **`lake_build` no Windows: o motivo de um processo encerrado por sinal sai no registro.** O código consultava `signal.SIGKILL`, que não existe lá, e quebrava com `AttributeError`.
- **Parquet gerado, sem arquivo bruto de origem, não reprova mais a auditoria quando declara do que foi gerado.** `LakeWriter.write_polars(..., generated_from="contratos")` grava `quantilica.generated_from` no rodapé (só com `src=None`), e o `lake audit` o aceita no lugar de `origin_file` e `origin_sha256`. Sem a declaração, `sem_proveniencia` continua valendo. A declaração só vale num dataset todo gerado; ao lado de Parquets convertidos do bruto, também é `sem_proveniencia`. Sem isso o `dominio-colunas` do `datasus` reprovava a auditoria e barrava a publicação da fonte.

## [0.29.0] - 2026-12-30

### Adicionado

- **`lake_build` retoma a execução iniciada com `force` e interrompida, em vez de recomeçar do zero.** A execução iniciada com `force` grava `{"event": "run_start", "force": true, ...}` na primeira linha do seu `.build/<run-id>.jsonl` (uma execução sem `force` continua sem cabeçalho; um arquivo sem o campo vale como sem `force`, então nada é migrado). Se ela for interrompida (sem linha de fecho), a chamada que a **retoma** o faz com `force` ainda ligado: as tarefas já `ok` são puladas e as demais são refeitas com `force=True`, reconvertendo por cima do que o lake guarda de antes. Retomam-na a chamada que passa o `run_id` da execução (com ou sem `force=True`) e a chamada sem `run_id` e sem `force` (uma execução não muda de modo no meio: retomá-la sem `force` pularia, como já convertidos, arquivos que o lake ainda guarda de uma versão antiga). **`force=True` sem `run_id` não retoma nunca: continua começando uma execução nova, como antes**, e deixa a interrompida como estava. O `run_id` de uma execução completa continua recusado com `LakeBuildError`, e `force=True` com o `run_id` de uma execução interrompida **sem** `force` também (ela não muda de modo). Tarefas que falharam seguem a regra de sempre: só são refeitas com `retry_errors`.
- `BuildSummary.force` (aparece em `to_dict()`; `format()` mostra `(force)` na linha de retomada) e a constante `RESUMES_FORCED_RUN` em `quantilica.analytics.lake_build`, para quem chama saber, sem comparar versões, que esta versão retoma execuções `force`.

### Alterado

- Retomar uma execução interrompida iniciada com `force` agora preserva o `force`: a chamada sem `run_id` e sem `force`, e a que passa o `run_id` dela, a retomam em modo `force`. Antes, um `run_id` igual ao de uma execução interrompida com `force=True` levantava `run ... already exists`. A chamada com `force=True` e sem `run_id` não mudou.

## [0.28.0] - 2026-12-30

### Adicionado

Formatos que deixavam colunas como texto, agora lidos pelos dois motores (DuckDB e Polars, mesmo resultado). Um contrato que não os declara lê exatamente o que lia antes: o `sha256`, o TOML e o dado de cada formato antigo não mudam (corpus de referência em `tests/lake_dourado_formatos/anteriores.json`). Nada é reinterpretado em silêncio: o valor fora do formato vira nulo, conta em `quantilica.cast_nulls` e entra no limite `max_invalid_frac` da coluna.

- **`dmy_mmm4` (data): `14-Dez-2007`, `14/dez/2007`, `5-jul-2010`.** Dia de um ou dois dígitos, mês de três letras em português ou inglês (qualquer caixa), separador `-` ou `/` e ano de quatro dígitos. É o irmão de ano longo do `dmy_mmm2` (que segue recusando o ano de quatro dígitos): a coluna que mistura `14-Dez-2007` e `14-dez-07` declara `formato = ["dmy_mmm4", "dmy_mmm2"]`.
- **`ddmmaa` (data): `211226`.** Exatamente seis dígitos, dia, mês e ano de dois dígitos; **exige `pivo_ano`** na coluna (o ano abaixo dele é 20aa, a partir dele 19aa). Dia e mês são validados (`290223` falha). **Cinco dígitos (`10405`) são recusados**: o zero perdido pode ser o do dia (01/04/05) ou o do mês (10/4/05), e adivinhar escolheria uma data errada em silêncio.
- **`dmmaa` (data), opt-in: `10405` é 01/04/05.** Exatamente cinco dígitos, dia de um dígito, mês e ano de dois; também exige `pivo_ano`. É o par do `dmmaaaa` para a coluna em que se sabe que o zero perdido é o do dia (planilha que gravou o número); declare-o só depois de conferir que nenhum valor da coluna só cabe na outra leitura (`formato = ["ddmmaa", "dmmaa"]`). Um mês que não existe nessa leitura (`25705`) falha.
- **`separador_milhar = "espaco"` (colunas numéricas): `2 154,00`.** Espaço, espaço não separável (U+00A0) ou espaço não separável estreito (U+202F) entre grupos de exatamente três dígitos também é separador de milhar, em `int32`, `int64`, `float64` e `decimal(p,s)`. As casas decimais seguem o `separador_decimal` da coluna (`","`, `"."`; sem declarar ou `"ambos"`, qualquer um). Soma-se às regras da coluna e não tira nenhuma (`1.008,00` segue valendo); grupo que não tem três dígitos (`2 15`, `2  154`), mistura de ponto e espaço (`1 234.567,8`) e inteiro sem o grupo inicial de 1 a 3 dígitos (`1234 567`) falham. Só entra no `sha256` e no TOML da coluna que o declara.
- **`dms_lat_dp` e `dms_lon_dp` (`float64`): `-12:29:43,653`.** Graus, minutos e segundos com dois-pontos, sem marcas, lidos como graus decimais (WGS84) pela mesma conta dos `dms_lat`/`dms_lon`. Os segundos aceitam vírgula ou ponto; o hemisfério é o sinal **ou** a letra (`12:29:43S`), exatamente um dos dois, e `12:29:43` sozinho falha; minutos e segundos abaixo de 60 e valor dentro de ±90 (±180). O `dms_lat`/`dms_lon` segue sem aceitar dois-pontos e o `_dp` segue sem aceitar marcas ou espaços: são formatos distintos para que nenhum contrato existente mude de resultado.
- **`hora_h` (hora do dia): `15h00`, `7h30`, `13h`.** Uma ou duas casas de hora, `h` em qualquer caixa e dois dígitos de minuto, ou só a hora cheia (`13h`). `24h`, `23h60`, `15h5`, `15h00min` e `15 h 00` falham.
- **`Field.separador_milhar`** (chave `separador_milhar` do TOML), `schema.THOUSANDS_SEPARATORS` e `schema.SPACE_THOUSANDS`.

### Alterado

- **A definição do contrato valida os formatos novos na carga (`ContratoInvalido`):** nome de formato desconhecido (a mensagem lista os que existem), `ddmmaa`/`dmmaa` sem `pivo_ano`, `pivo_ano` com formato de ano de quatro dígitos, `dmy_mmm4`/`ddmmaa`/`dmmaa` em coluna que não é `date`, `hora_h` fora de `time`, `dms_*_dp` junto de `separador_decimal`, `remover_prefixo`/`remover_sufixo` ou `separador_milhar`, e `separador_milhar` em coluna não numérica ou com valor que não seja `"espaco"`.
- **`ddmmaa` não pode ficar na mesma lista que `serial_excel` ou `aaaamm`, nem `dmmaa` com `serial_excel` (`ContratoInvalido`).** Leem os mesmos dígitos: `290223`, que não existe, sairia do `serial_excel` como 2694-08-07, sem contar falha.
- **Limites do espaço de milhar.** Com `separador_milhar = "espaco"`, `1 234,567` e `1 234.567` são 1234,567 (o espaço já é o milhar, então o outro separador é o decimal). O espaço estreito (U+202F) só vale entre os grupos: nas pontas ou junto do prefixo o valor falha e é contado.

### Verificado, sem mudança

- **`mmaaaa` já lê `MM/AAAA`** (`07/2021`, também `07-2021` e `07.2021`; mês de dois dígitos e ano de quatro): as 9.252 linhas de `tesouro-direto/estoque-do-tesouro-direto.mes_estoque` do lake convertem. O texto do contrato desse fetcher, que diz que o motor não lê, está desatualizado.
- **Vírgula como milhar e ponto como decimal (`2,963.26`) já era lido**, no modo automático e com `separador_decimal = "."`; `1,175,70`, `1,17,570` e `2,96.326` falham. Ganhou teste de tabela. A coluna que mistura `2.706,10`, `2,963.26` e `2 154,00` fica no modo automático com `separador_milhar = "espaco"`.

## [0.27.1] - 2026-12-29

### Alterado

- **O glossário de nomes de colunas ganha `cnpj_cpf`**, o documento que a fonte publica ora como CNPJ (14 posições), ora como CPF (11), sem separar. Os nomes de fonte `CNPJ/CPF` e `cpf_cnpj` deixam de ser sinônimos de `cnpj` e passam a ser sinônimos de `cnpj_cpf`. Antes, a auditoria de colunas (`lake audit --colunas`) tratava uma coluna já chamada `cnpj_cpf` como nome de fonte e mandava renomeá-la para `cnpj`, o que tornaria o nome falso para os registros de pessoa física. Agora `cnpj_cpf` conforma, `cnpj` segue valendo só para CNPJ, e a regra de tipo por palavra (`cnpj` e `cpf` pedem `string`) vale para o nome novo. A sugestão de nome do glossário para esses cabeçalhos passa de `cnpj` para `cnpj_cpf`.

## [0.27.0] - 2026-12-28

### Alterado

- **A conversão de um pacote (`.zip`, `.7z`, `.rar`) extrai para o disco de trabalho só os membros que serão lidos.** Antes o `.zip` era extraído inteiro e só então se escolhiam os membros; um pacote com gigabytes de anexos, documentação ou tabelas que a conversão não lê enchia o disco à toa e atrasava a escrita. Agora o pacote é listado primeiro (índice do ZIP, ou `7z l -slt` para `.7z` e `.rar`), a escolha (`members=` ou os membros de dados) é feita sobre os nomes e só os escolhidos são extraídos. O conjunto de membros lidos e a ordem são os mesmos de antes. Um pacote sem membro de dados, ou em que `members` não casa nada, falha antes de extrair qualquer coisa. Nomes de membro repetidos num `.zip` continuam ficando com o último, e um caminho com `..` ou absoluto continua não saindo da pasta de trabalho (no `.zip` o caminho é normalizado, como a extração do Python faz; no `.7z`/`.rar` o membro é recusado).

### Adicionado

- **`.rar` na conversão.** Passa pelo 7-Zip, como o `.7z`. É preciso um 7-Zip com o codec RAR: se a instalação não tiver (algumas distribuições a montam sem), o erro diz isso, em vez de "Unsupported format".
- **Um `.zip` com membro em método de compressão que o Python não lê (Deflate64) agora é convertido** pelo 7-Zip, só com os membros escolhidos; antes a extração falhava com `NotImplementedError`.

### Descontinuado

- **`compact_members` (`quantilica.analytics.lake`, `lake_manutencao`) emite `DeprecationWarning` a cada chamada.** É a ferramenta que migrava um dataset particionado por membro para arquivos agrupados; não tem substituto e será removida numa versão futura.

### Corrigido

- **O 7-Zip não espera mais teclado.** Toda chamada fecha a entrada padrão: um pacote protegido por senha falha na hora com `LakeError`, em vez de ficar parado. Não há prazo (`timeout`) nas chamadas: desempacotar um arquivo grande em disco lento pode levar horas. O binário `7z`, `7zz` ou `7za` é procurado nessa ordem.

## [0.26.0] - 2026-12-25

### Adicionado

- **`DatasetSpec.quote` e `DatasetSpec.escape`: o dialeto de aspas do CSV, declarado na spec.** Valem para `reader="duckdb"` (repassados a `read_csv`, como `LakeWriter.write_duckdb(quote=, escape=)` já fazia) e para `reader="polars"` (`quote` vira `quote_char`; o Polars não tem caractere de escape, a aspa se escapa dobrada, então `escape` tem de ser `None` ou igual a `quote`, senão o arquivo falha com `LakeError`). `quote=""` desliga as aspas. Sem declarar (`None`, o padrão), o DuckDB segue com a detecção automática (agora conferida, ver "Alterado") e o Polars com `"`. **Por que declarar:** a detecção do DuckDB lê uma amostra do arquivo e, num CSV com mais de 2.046 linhas de dados em que os únicos campos entre aspas duplas têm apóstrofo (o exportador que só põe aspas onde o texto tem `'`), escolhe `'` como *escape* das aspas e descarta o apóstrofo em silêncio: `"Santa Bárbara d'Oeste"` sai `Santa Bárbara dOeste` no Parquet, sem erro nem aviso. Com o primeiro campo entre aspas depois da amostra (entre 20 mil e 25 mil linhas, nas medidas com o DuckDB 2.0.1) a detecção nem vê as aspas e o campo com `;` quebra em duas colunas, também sem erro. Para um CSV com aspas duplas, declare `quote='"'` e `escape='"'`: os dois leitores dão o mesmo texto.

### Alterado

- **A conversão pelo DuckDB (`LakeWriter.write_duckdb`, `reader="duckdb"`) falha com `LakeError` quando o detector de dialeto escolhe `'` como aspas ou como escape. Uma conversão que antes passava gravando dado errado agora falha.** Sem `quote` e `escape` declarados, a escrita consulta o dialeto com `sniff_csv`, com as mesmas opções da leitura real e a mesma amostra, antes de ler; se `Quote` ou `Escape` for `'`, nada é gravado e o erro diz o arquivo, o dialeto detectado e a correção (declarar `quote='"'` e `escape='"'` no `DatasetSpec` ou na chamada de `write_duckdb`; um CSV que usa apóstrofo como aspas de verdade declara `quote="'"`). Com os dois declarados não há conferência. Só `quote='"'` não basta: o detector mantém `Escape="'"`, e a conversão segue falhando até declarar também `escape`. Quem declarar só `escape='"'` passa. O caso do defeito: CSV com 2.047 linhas de dados ou mais em que os únicos campos entre aspas duplas têm apóstrofo; a leitura devolvia `Santa Bárbara dOeste` no lugar de `Santa Bárbara d'Oeste`, sem erro. Vale também para um arquivo inteiro entre aspas duplas com apóstrofo. Arquivo sem aspas, com `""` ou abaixo de um vetor (2.047 linhas) não muda. O custo é uma passada do detector sobre a amostra de 20.480 linhas, a mesma da leitura (cerca de 3 ms por arquivo pequeno e 50 ms num CSV de 2 milhões de linhas). O leitor Polars e o caminho largo (PyArrow) não mudam. **Limitação conhecida, sem proteção:** com o primeiro campo entre aspas só depois da amostra do detector (entre 20 e 25 mil linhas, nas medidas com o DuckDB 2.0.1), ele não vê as aspas (`Quote` vazio) e um campo `"A;B"` vira duas colunas, em silêncio; declare `quote` para esses arquivos. Com vários arquivos na mesma leitura o dialeto é o do primeiro.

### Corrigido

- **A conversão de CSV largo (PyArrow, a partir de 1.000 colunas) não falha mais com `LakeError: ... repeated partition clash retry` quando duas ou mais chaves de partição têm a coluna de mesmo nome que só diverge do valor da partição em lotes tardios.** A leitura em lotes descarta a coluna que repete a partição e, quando um lote tardio diverge, recomeça mantendo-a como `<chave>_dado`; o caminho largo só tinha duas passadas, então a segunda chave que divergisse depois da primeira estourava. O limite agora depende do dado: no máximo uma passada a mais por chave de partição (cada recomeço fixa uma chave, então sempre converge), sem carregar o arquivo na memória e sem deixar Parquet parcial entre as passadas. O Parquet sai igual ao do caminho DuckDB (arquivos, linhas, tipos, ordem das colunas e rodapé). O caso sem divergência, e o de uma só chave, não mudam. Os avisos de colisão das passadas descartadas continuam no log.

## [0.25.1] - 2026-12-24

### Corrigido

- **Os nomes públicos de `quantilica.analytics.lake` voltam a ser reconhecidos pelo verificador de tipos.** Na 0.25.0 o módulo virou uma fachada que reexporta os submódulos sem o marcar (`X as X`), e o pyright dos fetchers reprovava cada import (`"LakeWriter" is not exported from module`). Em execução nada mudava.

## [0.25.0] - 2026-12-24

### Adicionado

- **Série anual no contrato de colunas: `anos = [primeiro, ultimo]`.** Uma entrada `[[coluna]]` com `anos` é um modelo de uma coluna por ano: `nome`, cada `nome_na_fonte` e, se quiser, `descricao` levam o marcador `{ano}` (exatamente uma vez nos nomes), e as demais chaves (`tipo`, `separador_decimal`, `sentinelas`, `unidade`...) valem para todos os anos. Exemplo: `nome = "valor_ano_{ano}"`, `nome_na_fonte = ["ANO {ano}"]`, `anos = [2000, 2099]`; o cabeçalho que é só o ano (`nome_na_fonte = ["{ano}"]`) e várias grafias (`["ANO {ano}", "Ano de {ano}"]`) também valem. Só ano de quatro dígitos. O contrato é resolvido contra o cabeçalho de cada arquivo: cada ano presente vira a coluna que uma declaração à mão daria, na posição da entrada e em ordem crescente, e o Parquet sai igual ao do contrato com uma entrada por ano (mesmo esquema, mesmas linhas e mesmo rodapé, menos `quantilica.contract.sha256`). Os anos de `anos[0]` até o maior presente que a fonte não traz ficam em `quantilica.missing_columns`; `obrigatoria = true` exige ao menos um ano. Quando a fonte publica um ano novo (por exemplo `ANO 2027`), a coluna entra sem mudar o contrato nem o `sha256`; um ano fora de `anos` (`ANO 2100` com `anos = [2000, 2099]`) é erro em qualquer política de `colunas_extras`, com a coluna e a faixa na mensagem, e `ANO 20266` (cinco dígitos) não é da série e segue a política de colunas extras. `anos[1]` é um teto de guarda contra erro de digitação da fonte, não depende do relógio. O `sha256` do contrato é calculado sobre a definição (o modelo e `anos`); o dos contratos sem série não muda. Erros de definição (`ContratoInvalido`): `anos` que não são dois inteiros de 1000 a 9999 em ordem, `{ano}` ausente ou repetido, nome com ano fora do padrão, `{ano}` em coluna sem `anos`, e coluna ou série que produz o mesmo nome no lake ou na fonte (duas séries não podem ter o mesmo modelo, qualquer que seja a faixa de cada uma). A leitura do contrato não depende do tamanho da faixa de `anos`.
- **`DataContract.resolve(nomes_da_fonte)`** devolve o contrato concreto (sem série, com o mesmo `sha256` da definição); os escritores e `match_columns` resolvem por conta própria (`Match.contract` traz o contrato resolvido). `fields` continua sendo o que foi declarado: quem lê `contract.fields` de um contrato com série recebe o modelo (`valor_ano_{ano}`) e deve usar `contract.resolve(colunas)` para ter as colunas concretas. `to_toml` grava a série como série. O `sha256` e o `to_toml` de um contrato resolvido seguem os campos de topo do próprio contrato (`colunas_extras`, `max_invalid_frac`, versão...), com as colunas da definição. `to_arrow_schema`, `to_polars_schema`, `validate` e `cast` recusam um contrato com série não resolvida, com uma mensagem que manda chamar `resolve`. Um contrato com `anos` lido por versão anterior da biblioteca falha com `chaves desconhecidas ['anos']`.
- **`quantilica.analytics.lake_comum`: o contrato empacotado e a mensagem de erro em uma linha, para o `lake.py` dos fetchers.** `load_packaged_contract(pacote, dataset_id, *, directory="contratos", suffix=".columns.toml")` lê `contratos/<dataset_id>.columns.toml` do pacote do fetcher por `importlib.resources` (funciona numa wheel), devolve o `DataContract` tipado, guarda em cache por argumentos (duas chamadas devolvem o mesmo objeto) e levanta `FileNotFoundError` quando o dataset não tem contrato. `one_line(exc, limit=1500)` junta as linhas aparadas da mensagem (sem mensagem, usa o `repr`) e corta em `limit` caracteres com `…`. Substituem as cópias de `contrato()` (em 28 fetchers) e de `_one_line`/`_uma_linha` (em 24). O módulo não depende do motor (`lake.py`).

### Alterado

- **`Match` (de `lake_tipos`) ganhou o campo obrigatório `contract`, só por palavra-chave** (o contrato com a série resolvida): quem constrói `Match` à mão precisa passá-lo (`Match(pairs, contract=...)`); quem só lê o resultado de `match_columns` não muda.
- Mudança interna, sem efeito para quem usa: o módulo `quantilica.analytics.lake` foi dividido em módulos menores (`lake_modelo`, `lake_escritor`, `lake_leitura` e outros), e continua exportando os mesmos nomes, com as mesmas assinaturas. Dentro deles, as duas maiores funções de escrita (a conversão de CSV largo por PyArrow e a conversão por DuckDB de `write_duckdb`) foram divididas em funções menores, com a mesma saída.

## [0.24.2] - 2026-12-23

### Corrigido

- **Pacote `.7z` com o mesmo nome de arquivo em pastas diferentes não perde mais dados.** A extração usava `7z e`, que achata a árvore e, com `-y`, deixava só o último de `a/dados.csv` e `b/dados.csv`. Agora usa `7z x`: os caminhos são preservados (como no `.zip`), `members=` casa o caminho do membro ou o nome-base, e um arquivo extraído fora da pasta de trabalho é recusado com `LakeError`.

## [0.24.1] - 2026-12-22

### Corrigido

- Teste `test_lake_colisao_cabecalho`: só remove a coluna `ano` do Parquet quando ela está presente.

## [0.24.0] - 2026-12-22

### Alterado

- **Colunas declaradas no contrato e ausentes na era da fonte não são mais gravadas como colunas de nulos.** Tanto `write_duckdb` quanto `conform_polars`/`write_polars` passam a omitir do Parquet as colunas do contrato ausentes no cabeçalho do arquivo, mantendo-as registradas em `quantilica.missing_columns`. Isso reduz o tamanho dos rodapés em contratos largos, preserva a distinção entre coluna inexistente e coluna toda nula na evolução de esquema e recompõe a união pelos leitores (`union_by_name` no DuckDB e `scan_dataset` no Polars).

### Corrigido

- **CSVs ultra-largos (`>= 1.000` colunas) em `write_duckdb` passam a ser lidos em fluxo via `pyarrow.csv` (blocos de 16 MiB agrupados em row groups) e conformados em lotes de colunas no Polars.** Contorna tanto a lentidão extrema e o spill em disco do DuckDB 2.x quanto o pico de memória de `Utf8View` do Polars em arquivos com milhares de colunas, preservando a grafia exata do cabeçalho, a escrita em row groups via `ParquetWriter`, os limites globais de falha de cast e a resolução de colisão com chaves de partição entre lotes (arquivos com cabeçalho literalmente duplicado ou `quote=""` seguem no DuckDB).

### Adicionado

- **Coluna do contrato com o nome de uma chave de partição: comportamento documentado e coberto por teste.** Já era assim (nenhuma mudança de código, nenhum contrato muda): uma coluna `ano` do contrato, com a fonte trazendo também um `ano` próprio e a partição `ano=2024`, **não é erro**. Se os valores repetem a partição, a coluna é descartada (a chave a fornece, no caminho do arquivo); se diferem, a coluna é gravada como `ano_dado` (`ano_dado_2` se esse nome já existe no contrato), com um aviso (`column 'ano' collides with partition 'ano' and differs from it in N row(s)`) e a nota `quantilica.partition_renamed` no rodapé; `Ano`/`ANO` são sempre renomeadas. Vale igual em `write_duckdb` e `write_polars`, e para a coluna que chega por `nome_na_fonte` diferente. Para escolher o nome de saída, declare a coluna com outro nome (`nome = "ano_indicador"`, `nome_na_fonte = ["ano"]`). Os testes e o texto de `schema.py` descrevem as regras.
- **Coordenadas em graus, minutos e segundos: `formato = "dms_lat"` e `"dms_lon"` em colunas `float64`.** O texto `23°32'51"S` vira graus decimais WGS84 (`-23.5475`; sul e oeste negativos). Gramática: graus de 1 a 3 dígitos, minutos de 1 ou 2 e segundos de 1 ou 2 com fração opcional de até 9 dígitos, ponto ou vírgula (`24°52'53,8"S`, `23°32'51.2"S`); as marcas são `°`, `'` e `"` (também `º ˚`, `′ ’`, `″ ”` e duas apóstrofes) ou só espaços (`23 32 51 S`); o hemisfério é **uma letra** (`N S` em `dms_lat`; `E W L O` em `dms_lon`, em qualquer caixa, antes dos graus ou depois dos segundos, e também entre os segundos e as aspas: `10°27'53S"`, que a ANAC usa nas listas de aeródromos excluídos e de helipontos públicos) **ou um sinal** (`-23 32 51.2`, `+47 53 15`), exatamente um dos dois. Graus, minutos e segundos são obrigatórios; minutos e segundos ficam abaixo de 60; o valor fica em ±90 (`dms_lat`) ou ±180 (`dms_lon`). É falha de cast (conta em `cast_nulls` e no `max_invalid_frac`, nunca nulo silencioso): sem hemisfério nem sinal (`23°32'51"`), sinal junto com letra, duas letras, letra do outro eixo (`E` numa latitude: acha a coluna trocada), segundos ausentes (`23°32'S`), graus ou minutos decimais, forma compacta `233251S`, aspas repetidas, fora da faixa. O valor não é arredondado: é `(graus*3600 + minutos*60 + segundos) / 3600`, uma só divisão de uma soma exata de segundos (`23°32'51"S` dá exatamente `-23.5475`). Não combina com `separador_decimal` nem com `remover_prefixo`/`remover_sufixo` (erro de definição), e `formato` em `float64` só aceita estes dois nomes, um por coluna. Nos dois motores, com paridade bit a bit (o Polars divide por escalar multiplicando pelo inverso, um ulp fora do quociente arredondado do DuckDB; a divisão do Polars usa um divisor-coluna para igualar). Uma coluna que já chega **numérica** no quadro (planilha) é lida como graus decimais e não passa pela gramática do texto, mas passa pelo limite: valor acima de ±90 (`dms_lat`) ou ±180 (`dms_lon`), como `233251.0` (o `23 32 51` compacto) ou `500.0`, é falha de cast e conta em `cast_nulls`. Conferido em 191,8 mil latitudes e 191,8 mil longitudes das listas de aeródromos e helipontos da ANAC: 100% convertem nos dois motores, com resultado idêntico, e batem com as colunas decimais da própria fonte a menos de 0,001 grau, exceto 36 linhas de uma longitude com `E` cuja coluna decimal discorda do texto. O `sha256` dos contratos existentes não muda. O Polars lê os campos da coordenada com uma só passada da regex (`str.extract_groups`), em vez de uma por campo: 1 milhão de valores passam de cerca de 13 s para cerca de 3,5 s, com resultado idêntico bit a bit (conferido contra a versão anterior em 20 mil valores).
- **Formatos de `time` sem separador: `hhmm` e `hh`.** `hhmm` lê exatamente quatro dígitos `HHMM` (`0730`, `1945`, `0000`; hora até 23 e minuto até 59: `2400` e `1960` são falha) e `hh` lê exatamente dois dígitos, a hora cheia (`13` vira `13:00:00`; o saeb 2001 e 2003 trazem `13  `, que o aparo da coluna deixa em `13`). Com o zero à esquerda perdido (`730`, `7`) o valor **não** converte: é falha de cast, nunca um palpite. Valem sozinhos, em lista (`formato = ["hhmm", "hh"]`) ou junto de `hms`/`hm`/`hms_ou_hm`, com `sentinelas` e `max_invalid_frac` como nos outros formatos. Conferido nas turmas do saeb 2001 (23 mil horários, todos convertem) e 2003 (17,7 mil: 20 falhas, valores como `18**` que a própria fonte corrompeu). Nos dois motores, com paridade; o `sha256` dos contratos existentes não muda.
- **Formato de instante `sas2`: `DDMMMAA:HH:MM:SS`** (`timestamp` e `timestamp_utc`; o saeb 2021 traz `DT_PREENCHIMENTO_P` e `DT_PREENCHIMENTO_D` assim, por exemplo `16NOV21:09:17:16`). É o `sas` com ano de dois dígitos: dia de um ou dois dígitos, mês de três letras **em português ou inglês, em qualquer caixa** (`NOV`, `DEZ`/`DEC`, `MAI`/`MAY`), ano de dois dígitos e `:HH:MM:SS` com os segundos obrigatórios e fração de até 6 dígitos; hora até 23, minuto e segundo até 59, dia validado contra o mês, sem deslocamento de fuso (em `timestamp_utc` o texto é lido como UTC). A coluna **precisa** declarar `pivo_ano` (abaixo dele o ano é `20aa`, a partir dele `19aa`); `sas2` sem `pivo_ano` é erro de definição. Não se sobrepõe ao `sas` (ano de quatro dígitos), então `formato = ["sas", "sas2"]` funciona. Conferido nas 59 mil datas do saeb 2021 da educação infantil: todas convertem nos dois motores. Nos dois motores, com paridade; entra no `sha256` pelo `formato` e pelo `pivo_ano`.
- **`ymd_zero` e `dmy_zero` aceitam o ponto final e a fração zero.** A hora zero pode vir com um ponto sem dígitos (`2020-01-01 00:00:00.`, `01/02/2020 00:00:00.`) ou com qualquer fração de zeros (`.0`, `.000000`), com ou sem `Z`/deslocamento depois. Hora diferente de zero, fração não zero (`00:00:00.5`), dois pontos (`00:00:00..`) e ponto numa data sem hora (`2020-01-01.`) continuam sendo falha de cast. Nos dois motores, com paridade; só aceita mais textos, então nenhum resultado existente muda e o `sha256` não muda.
- **Formato de data `dmy2` e `pivo_ano`: ano de dois dígitos com pivô declarado.** `dmy2` lê `dd/mm/aa` (também com `-` e `.`: `31/12/21`, `1/2/03`); como dois dígitos são ambíguos, a coluna **precisa** declarar `pivo_ano` (inteiro de 1 a 99): o ano abaixo dele é `20aa` e, a partir dele, `19aa` (`pivo_ano = 50`: `49` é 2049 e `50` é 1950; `pivo_ano = 30`: `29` é 2029 e `30` é 1930). `dmy2` sem `pivo_ano` é erro de definição do contrato, e `pivo_ano` em coluna sem formato de ano de dois dígitos também. Um ano de quatro dígitos é falha de cast (use `dmy`); dia e mês são validados. O mesmo `pivo_ano` passa a valer, de forma opcional, para `dmy_mmm2` e `dmy_mmm2_opt` (que seguem com pivô 50 sem ele, então nenhuma coluna existente muda de resultado); numa lista de formatos o pivô é um só para todos os de ano de dois dígitos. Nos dois motores, com paridade; entra no `sha256` só nas colunas que declaram `pivo_ano` (o hash dos contratos existentes não muda); `Field` ganha `pivo_ano`; `to_toml`/`from_toml` fazem ida e volta.
- **Formatos de data `ddmmaaaa` e `dmmaaaa`** (`date`): `ddmmaaaa` lê oito dígitos sem separador, dia, mês e ano (`31122021`); o dia e o mês são validados (`31022021` e `01132021` são falha de cast). Sete dígitos (`1122021`, o zero do dia perdido, por exemplo numa planilha) **não** valem para `ddmmaaaa`: um valor assim é falha, nunca um palpite. Quem quer repará-lo declara `dmmaaaa` (exatamente sete dígitos, dia de 1 a 9 e **ano em 19xx ou 20xx**, nunca se sobrepõe ao `ddmmaaaa`; um `ddmmaaaa` cortado no último dígito, como `3112202`, não vira 03/11/2202: o ano fora dos dois séculos faz dele uma falha de cast. Um cortado cujo ano ainda termina em 19xx ou 20xx, como `3112019`, não se distingue de uma data real, então o formato serve a uma coluna que se sabe ter perdido só o zero do dia), sozinho ou na lista `formato = ["ddmmaaaa", "dmmaaaa"]`. Nos dois motores (`write_duckdb`, `write_polars`, `conform_polars`), com paridade; o `sha256` dos contratos existentes não muda.
- **Literais antes e depois do número: `remover_prefixo` e `remover_sufixo`.** Coluna numérica (`int32`, `int64`, `float64`, `decimal(p,s)`) declara listas de literais que podem acompanhar o número na fonte, e o motor os tira antes de ler o valor: `remover_prefixo = ["R$"]` lê `R$ 1.234,56` como `1.234,56` e `remover_sufixo = ["%"]` lê `80,0%` como `80,0` (`["KG", "kg"]` para `318 KG`, `["m"]` para `18 m`). Regras: o literal é **opcional** em cada valor (`1.234,56` continua válido); a comparação é **exata, com a caixa** (`kg` não tira `KG`: declare as duas grafias); no máximo um literal sai de cada ponta, junto com os espaços entre ele e o número (`R$1,00` e `R$   1,00` valem); um sinal antes do prefixo é mantido (`-R$ 5,00` vale `-5,00`); os sentinelas da coluna são comparados com o texto como veio, antes de os literais saírem; um valor que é só o literal (`R$`, `%`) ou cujo resto não é número é **falha de cast** (conta em `cast_nulls` e no `max_invalid_frac`, e o exemplo da mensagem é o valor original), nunca nulo silencioso. Coluna que já chega numérica no quadro não passa pela decoração. `check_definition` recusa a decoração em tipo não numérico, lista que não seja de textos, literal vazio, com espaço ou caractere de controle nas pontas, acima de 32 caracteres ou mais de 16 por lista, repetido, que termine (prefixo) ou comece (sufixo) em dígito, sinal ou separador decimal, e um literal que seja prefixo (ou sufixo) de outro da mesma lista, porque o removido dependeria da ordem. Nos dois motores (`write_duckdb`, `write_polars`, `conform_polars`), com paridade; entra no `sha256` do contrato só nas colunas que declaram (o hash dos contratos existentes não muda); `Field` ganha `remover_prefixo` e `remover_sufixo`; `to_toml`/`from_toml` fazem ida e volta. Ainda sem parser: coordenadas em graus/minutos/segundos e número com unidade variável dentro do texto.
- **Cabeçalhos da fonte que só diferem na pontuação (`Q67` e `Q6_7`) no mesmo arquivo.** Duas colunas do contrato podem declarar `nome_na_fonte` que dobram igual (ignorando caixa, acento e pontuação), desde que cada uma os declare explicitamente e os textos sejam distintos mesmo ignorando só a caixa: `check_definition` deixa de recusar `["Q67"]` numa coluna e `["Q6_7"]` em outra. No casamento (`match_columns`, que serve `write_duckdb`, `write_polars`, `write_member` e `conform_polars`), um cabeçalho que dobra para mais de uma coluna vai para a que declara o nome **exato** (com pontuação e caixa) e, não havendo, para a que só difere na caixa; um cabeçalho que só casa pelo dobrado (`Q-6-7`) com mais de uma candidata é `TiposError`/`LakeError` que lista as colunas candidatas e os nomes que declaram. Com uma única candidata o casamento é o de antes (ignora pontuação), inclusive a precedência do sinônimo declarado de outra coluna sobre o nome da própria coluna; uma coluna que declara os dois nomes continua sendo uma só (os dois cabeçalhos no mesmo arquivo seguem sendo erro). Dois nomes de coluna que só diferem na pontuação, o mesmo sinônimo em duas colunas ou sinônimos que só diferem na caixa continuam sendo erro de definição. Nenhum contrato válido antes muda de resultado nem de `sha256`.
- **`GroupMember(period=...)` e `write_member(period=...)`: o mês do membro no rodapé, sem coluna `mes`.** Um grupo anual cujo Parquet tem a competência como dado (`competencia`, `date`) e nenhuma coluna `mes` passa a ter perfil mensal no `quantilica-core`: cada membro declara o seu mês (`"AAAA-MM"`; também `"AAAAMM"`, `date` ou `datetime`) e a entrada dele em `quantilica.members` ganha o campo `period`, sem acrescentar coluna ao arquivo. O rodapé ganha `quantilica.member_period` (versão do formato, `1`; constantes `META_MEMBER_PERIOD` e `MEMBER_PERIOD_VERSION`), gravado só quando algum membro tem período. Com `member_stats=True` o perfil do core soma linhas e nulos exatos por mês, como já fazia com a coluna de membro `mes`. Regras: todos os membros do grupo têm período ou nenhum tem, e isso vale para o grupo final, os membros da chamada **e** os mantidos do arquivo (`write_group` e `write_member` recusam a gravação que deixaria o rodapé misto, com `LakeError`; `prune=False` ou `write_member` sobre um arquivo sem período, por exemplo); `write_member(period=...)` grava também o `null_counts` do membro, de que o perfil mensal precisa; o período tem de estar no `ano` (e no `mes`) das partições; formato inválido ou mês fora de 1-12 levanta `ValueError`; `period` passa a ser nome reservado de entrada (`ENTRY_FIELDS`), não pode ser coluna de membro. Um `period` diferente do registrado na entrada torna o membro desatualizado (é regravado; um arquivo gravado antes do campo é reescrito uma vez ao declará-lo), e `period=None` não grava nada e também conta como diferença: a entrada mantida que tem período fica desatualizada (é regravada sem ele) em `write_group` e `write_member`, nunca fica misturada. `member_matches` e `_entry_is_current` aceitam `period` (`strict_period=True` compara sempre, como os escritores; sem ele, `None` continua não comparando nada). Quem não passa `period` grava o mesmo rodapé e as mesmas entradas de antes. O perfil mensal exige o `quantilica-core` que lê o `period` (o posterior ao 0.37.0). **Um core anterior não recusa o arquivo**: ignora a chave `quantilica.member_period` e o campo `period` e lê o grupo como perfil anual, sem erro nem aviso (só um core que conhece a chave recusa uma versão dela maior que a dele). O analytics não verifica o core ao gravar (as constantes são declaradas aqui, como as de `schema_version`), então o piso de `quantilica-core` do `pyproject.toml` precisa subir para a versão que lê o `period` antes de se usar `period` (anotado como PENDENTE no `pyproject.toml`; a versão não sobe aqui).

### Corrigido

- **`write_member` regrava, com contrato, um membro de mesma chave que está sozinho num arquivo agrupado legado (e o contrário).** O arquivo antigo, sem contrato, tem colunas da fonte (`municipio`); o membro novo chega conformado (`nome_municipio`). O `UNION ALL BY NAME` com as linhas do membro substituído já filtradas mantinha as colunas legadas, e a gravação ordenada as selecionava de um arquivo que só tem o membro novo: `Binder Error: Referenced column ... not found`, também com `force=True`, porque a checagem de mistura só olha os outros membros e não havia nenhum. Agora, quando o membro substituído é o único do arquivo e tem outra forma (sem contrato contra tipado, ou tipado por outro contrato), o arquivo é regravado só com o membro novo, sem as colunas antigas (nada de mistura). Quando sobram outros membros legados e o novo é tipado, nada muda: `LakeError` de mistura, que `force=True` resolve deixando só o membro novo. Arquivos já tipados pelo mesmo contrato não mudam de formato nem de ordem de colunas.

## [0.23.0] - 2026-12-18

### Alterado

- **`limpeza = "digitos"`: letra no valor é falha de cast, não é mais descartada.** Antes, `12.ABC.345/01DE-35` virava `00000123450135` como sucesso (as letras eram removidas e o resto completado com zeros). Agora qualquer letra (ASCII ou não) no valor, depois de aparado, faz o valor virar nulo e contar em `cast_nulls`. Um `float` continua sendo falha (`1.0` não é código). Muda o resultado de contratos que usam `digitos` sobre fonte com letras; o `sha256` dos contratos não muda.

### Adicionado

- **`limpeza = "alfanumerico"`** para identificador que pode trazer letras (o CNPJ alfanumérico da Receita Federal): tira a máscara (tudo que não é `0-9A-Za-z`), converte para maiúsculas (`12.abc.345/01de-35` vira `12ABC34501DE35`) e, com `tamanho = N`, completa com zeros à esquerda só o valor de dígitos; um valor com letra precisa ter exatamente `N` caracteres. Letra fora de `A-Z` (`É`) é falha. Nos dois motores (`write_duckdb`, `write_polars`, `conform_polars`), com paridade; entra no `sha256` do contrato.
- **`minimo = M`** (1 a `tamanho`; só com `tamanho` e `digitos`/`alfanumerico`): um valor com menos de `M` caracteres é falha de cast, em vez de ser completado com zeros. Serve para só consertar o zero inicial perdido (`minimo = 7` num CEP de 8 dígitos: `28020` deixa de virar `00028020`). Entra no `sha256` só nas colunas que o declaram.

### Corrigido

- `conform_polars` não perde mais linhas quando a única coluna da fonte que casa com o contrato é um `float` indo para uma coluna `string` (o valor nulo era um literal e o resultado encolhia para uma linha); uma coluna do contrato ausente da fonte também passa a ter o comprimento do quadro.
- **Tipagem do contrato tipado do lake.** Anotações e estreitamentos de tipo em `lake.py` e `lake_tipos.py` zeram os erros do `pyright`; sem mudança de comportamento.

## [0.22.1] - 2026-12-18

### Corrigido

- **O piso do `quantilica-core` sobe para 0.36.0.** O 0.22.0 usa `DatasetDescriptor(schema_version=...)` e as constantes `SCHEMA_VERSION` e `META_SCHEMA_VERSION`, que só existem no `quantilica-core` 0.36.0; com o core 0.35.0 ou anterior, o lake tipado falhava com `TypeError`. - **O piso do `polars` sobe para 1.37.0.** Com o `polars` 1.36 ou anterior, a conversão de colunas `decimal` tipadas (inclusive com expoente) falha com `not yet implemented for dtype: decimal`.

## [0.22.0] - 2026-12-18

### Alterado

- **Piso do `pyarrow` sobe para 22.0.0 em todas as versões do Python** (antes 15, 18 no 3.13 e 22 só no 3.14). Com o `pyarrow` 21 ou anterior, o valor lido de uma coluna `time64[us]` (tipo `time` do contrato tipado) vem errado; o piso do `pandas` de teste sobe para 2.2.3 (compatível com numpy 2).

### Adicionado

- **Casamento do cabeçalho: o nome da coluna é sinônimo só dela.** Um `nome_na_fonte` declarado por outra coluna passa a ter prioridade sobre o nome da própria coluna no casamento, e `check_definition` deixa de recusar essa combinação: num contrato com `cnpj` e `cnpj_basico` (`nome_na_fonte = ["CNPJ"]`), o cabeçalho `CNPJ` vai para `cnpj_basico` em qualquer ordem das colunas, e `cnpj` casa com o seu próprio `nome_na_fonte`. Segue sendo erro de definição duas colunas declararem o mesmo `nome_na_fonte`, ou dois nomes de coluna que só diferem em pontuação. Nenhum contrato válido antes muda de resultado (o caso só existia como erro).
- **Limpeza declarativa de texto por coluna (`limpeza`, `tamanho`).** Coluna `tipo = "string"` pode declarar `limpeza = "aparar"` (tira espaços, tabulações e quebras de linha das pontas antes de procurar vazio e sentinelas: `NORDESTE       ` vira `NORDESTE`, `" - "` casa a sentinela `-`) ou `limpeza = "digitos"` (remove tudo que não é dígito: `33.000.167/0001-01` vira `33000167000101`), esta com `tamanho = N` opcional (1 a 64: completa com zeros à esquerda e trata mais de `N` dígitos como falha). Sem nenhum dígito, ou com mais que `tamanho`, o valor vira nulo, conta em `cast_nulls` e entra no `max_invalid_frac` como qualquer falha de cast (`LakeError`/`TiposError` acima do limite, com exemplos). Nos dois motores (`write_duckdb`, `write_polars`, `conform_polars`), com paridade; coluna já numérica chega como texto à limpeza (um `float` continua sendo falha). Em outro tipo, ou `tamanho` sem `digitos`, é erro de definição do contrato. Entram no `sha256` do contrato só nas colunas que os declaram (o hash dos contratos existentes não muda); `Field` ganha `limpeza` e `tamanho`; `to_toml`/`from_toml` fazem ida e volta.
- **`ymd_zero` e `dmy_zero` aceitam `Z` e deslocamento de fuso.** Depois da hora zero (`T00:00:00` ou espaço), o texto pode trazer `Z` ou `±HH`, `±HHMM`, `±HH:MM` (`2019-01-31T00:00:00Z`, `2024-05-01T00:00:00-03:00`, `31/12/2024 00:00:00Z`): a data é a parte local escrita (sem conversão de fuso) e a hora local continua obrigatoriamente zero (`2024-05-01T03:00:00Z` é falha). O sufixo sem hora (`2024-05-01Z`) e um deslocamento fora de `±14:59` seguem sendo falha. Nos dois motores, com paridade. Antes, `Z` e deslocamento eram falha e a fonte precisava cortar o texto antes.
- **Correções da revisão final (colunas reservadas, `time`, `write_member`).**
  - `write_member` recusa uma coluna `_origem` (em qualquer caixa) vinda da fonte, com a mesma mensagem do `write_group`, em vez de apagá-la; com ou sem contrato.
  - `write_member` passa o quadro por `plain_table` antes de mesclar: `time` fica `time64[us]` (o Polars grava nanossegundos) e o grupo não é convertido para ns; `TIME_NS` junto de `TIME` unifica em `TIME`, como já era com `TIMESTAMP_NS`.
  - **Colunas reservadas têm tipo.** `geom_wkb` e `geom_wkb_original` devem ser binárias (texto, de CSV ou de um quadro, é erro: "geom_wkb precisa ser binário; o conversor deve decodificar o WKB antes"); `bbox_*` viram `float64` (numérico por cast; texto por conversão estrita com ponto decimal, falhas contadas em `cast_nulls` e sujeitas ao `max_invalid_frac` do contrato; tipo impossível é erro); `geom_status` e `_origem` ficam texto. Vale em `conform_polars`, `write_polars`, `write_duckdb`, `write_member` e, para quadros Polars de membros tipados, `write_group`. Consequência: um CSV com `geom_wkb` passa a ser recusado em `write_duckdb`, e `bbox_*` de CSV sai `double`, não texto (a auditoria de colunas não acusava o texto por acaso: acusava `tipo_proibido`).
  - **Reservada com outra grafia** (`GEOM_WKB`, `Geom WKB`, `Bbox_MinX`, `_ORIGEM`) é reconhecida e grava com o nome reservado canônico; nunca vira texto nem extra. Duas colunas da fonte para a mesma reservada são erro; todos os nomes reservados ficam fora dos nomes das extras. `Match.reserved` passou a ser `[(nome na fonte, nome reservado)]`; novas funções públicas `reserved_key`, `reserved_field` e `check_reserved_dtype`, e `check_failures`/`cast_report` aceitam `extra_fields`. O `select` final de `conform_polars` agora está sob o mesmo tratamento de erro: uma coluna extra binária que não é UTF-8 dá `TiposError`, não um `ComputeError` cru.
  - `time` já tipado em Polars (`pl.Time`) com fração abaixo de 1 µs conta como falha (nulo + `cast_nulls`, respeitando `max_invalid_frac`) em vez de estourar `ArrowInvalid` na gravação.
- **Desempenho do caminho Polars com contrato tipado** (`conform_polars`, `LakeWriter.write_polars(contract=)`): de dezenas de segundos por milhão de linhas e coluna para menos de 1 s, com o mesmo resultado byte a byte (a tabela de paridade DuckDB×Polars, um teste de paridade em 20 mil linhas sujas sintéticas e a comparação com a saída da versão anterior em 300 mil linhas passam). Em 1 milhão de linhas, por coluna: `decimal(18,2)` com `separador_decimal` 18,5 s → 0,4 s, `decimal` no modo automático 36,7 s → 1,4 s, `int32` 4,3 s → 0,5 s, `float64` 6,7 s → 0,3 s, data `dmy` 2,2 s → 0,4 s; as sete colunas do benchmark juntas, 54 s → 1,6 s no `conform_polars` e 58 s → 2,8 s no `write_polars` (o `write_duckdb` do mesmo contrato leva 3,8 s). O que mudou: o texto limpo (sentinelas e espaços) de cada coluna é calculado uma vez e guardado, em vez de reescrito dentro de cada parser; um `DataFrame` é parseado uma vez e as falhas são contadas sobre o resultado; o ramo de notação científica de `decimal(p,s)` (o mais caro) só entra quando a mesma passada que conta as falhas encontra um valor assim, e num `DataFrame` só nas linhas que o têm (uma regex em vez de doze extrações); com `separador_decimal` declarado a cadeia de regras numéricas vira uma regex de validade e uma passada de `replace` literal. `polars_parse(f, c, exponent=False)` é a nova chave do ramo do expoente (o padrão `True` não muda). `benchmarks/conform_polars.py` mede cada parser, o contrato inteiro, `write_polars` e `write_duckdb` com dados sintéticos e compara a saída com uma anterior (`--golden`/`--compare`). Não foi preciso um `write_polars(engine="duckdb")`: o caminho Polars ficou no nível do DuckDB ou abaixo dele nas colunas decimais.
- **Tipo `time` (hora do dia) no contrato tipado.** `tipo = "time"` (Polars `pl.Time`, DuckDB `TIME`, `time64[us]` no Parquet; o Polars grava nanossegundos e `plain_schema` normaliza para microssegundos) exige `formato`: `hms` (`HH:MM:SS`, `9:05:00`, fração de até 6 dígitos), `hm` (`HH:MM`) ou `hms_ou_hm` (os dois); hora até 23 (`24:00:00` é falha), minuto e segundo até 59. Vale lista de formatos, sentinelas por coluna e `max_invalid_frac` como nos outros tipos; `to_toml`/`from_toml`/`sha256`, `parse_type`/`type_name` e `check_definition` o conhecem, e uma coluna já `Time` no frame Polars passa direto. Nos dois motores, com paridade. `lake_nomes`: nomes `hora_*` esperam `time` (`tipos_logicos_esperados`) e `tipo_logico_de_arrow` reconhece `time32`/`time64`; a auditoria de colunas aceita `time` e acusa `hora_*` gravada como texto ou número (`tipo_proibido`).
- **`separador_decimal = "ambos"`** para `float64` e `decimal(p,s)`: a coluna usa `.` ou `,` como separador decimal, um só por valor, e **nunca** separador de milhar. É uma escolha explícita do contrato (a fonte não usa milhar): `-12,5`, `12.5`, `,5`, `.5`, `1,5E-3` e `1.5e3` valem; `1,000` vale 1,0 e `1.234` vale 1,234 (sem a ambiguidade do modo automático); `1.234,56`, `1,234.56`, `1,2,3` e `1.2.3` são falha. Em `decimal(p,s)` o valor ainda precisa caber nas `s` casas. Inteiros recusam `"ambos"` (erro de definição do contrato). Nos dois motores, com paridade; entra no `sha256` do contrato.
- **Formatos de instante com data separada por hífen:** `dmy_hms_hifen` (`DD-MM-AAAA HH:MM:SS`) e `dmy_opt_hms_hifen` (hora opcional: só a data vale 00:00:00), com as mesmas validações de hora (até 23), minuto e segundo (até 59), fração (até 6 dígitos) e fuso opcional dos congêneres com `/` (`dmy_hms`, `dmy_opt_hms`). Nos dois motores, com paridade.
- **Formato de instante `dmy_mmm2_opt`** (`timestamp` e `timestamp_utc`): `DD/mmm/AA` e `DD-mmm-AA` (o mesmo parser de data do `dmy_mmm2`: mês de três letras em português ou inglês, qualquer caixa, ano de dois dígitos com pivô 50, dia validado contra o mês) opcionalmente seguido de ` HH:MM:SS` (fração de até 6 dígitos, hora até 23, minuto e segundo até 59, sem fuso); só a data vale 00:00:00. Serve a colunas que são `timestamp` porque algumas linhas trazem hora real e outras trazem `dd/mmm/aa`; combina em lista com `dmy_opt_hms` e `sas_opt`. Nos dois motores, com paridade.
- **Colunas reservadas do motor passam direto pelo contrato tipado.** `geom_wkb`, `geom_status`, `geom_wkb_original`, `bbox_minx`/`bbox_miny`/`bbox_maxx`/`bbox_maxy` e `_origem` (`lake_nomes.RESERVADOS`) não são mais erro com `colunas_extras="erro"` nem viram texto com `"manter_normalizada"`: `match_columns` as devolve em `Match.reserved`, fora de `pairs` e de `extras`, e `conform_polars`, `write_polars` e `write_duckdb` (e, por `conform_polars`, `write_member` e `write_group`) as gravam intactas (tipo e valor originais, por exemplo `geom_wkb` binário e `bbox_*` `float64`), depois das colunas do contrato e das extras mantidas, na ordem da fonte. O rodapé segue com `quantilica.contract.*`, `schema_version`, o SHA-256 e `cast_nulls` das colunas do contrato, e a auditoria de colunas não as acusa. **Mudança:** declarar uma coluna reservada no contrato agora é erro de definição (`nome reservado do motor`); antes só `_origem` falhava, por causa do padrão de nome. Um nome reservado que o contrato casa por `nome_na_fonte` continua uma coluna do contrato.
- **Lista de formatos por coluna e formatos novos de data e instante.**
  - `formato` de uma coluna `date`/`timestamp`/`timestamp_utc` aceita uma lista (`formato = ["dmy_zero", "sas_zero", "dmy_mmm2"]`), tentada em ordem: o primeiro formato que reconhece o texto vence (`COALESCE` dos parsers, nos dois motores) e o valor só é falha se nenhum casar; a mensagem de falha lista os formatos. Os formatos devem ser mutuamente exclusivos: a ordem só decide quando dois casam com o mesmo texto (`202412` é `aaaamm` e `serial_excel`). A validação recusa lista vazia, formato desconhecido (ou de outro tipo de coluna) e repetido. Uma lista de um item é o próprio formato; `to_toml`/`from_toml` fazem ida e volta, `Field.formato` guarda tupla e `DataContract.sha256()` inclui a lista (o hash de um contrato com formato simples não muda; a ordem da lista entra). Novo `schema.formatos_de(field)`.
  - Formato de `date` `dmy_mmm2` (`01/mar/12`, `01-mar-12`): mês de três letras em português ou inglês, qualquer caixa; ano de dois dígitos com pivô 50 (00–49 vira 2000–2049, 50–99 vira 1950–1999); ano de quatro dígitos, mês ou dia inválidos são falha.
  - Formatos de instante com hora opcional `dmy_opt_hms` (`DD/MM/AAAA` ou `DD/MM/AAAA HH:MM:SS`), `ymd_opt_hms` (`AAAA-MM-DD` ou com hora, `T` ou espaço) e `sas_opt` (`DDMMMAAAA` ou `DDMMMAAAA:HH:MM:SS`), para colunas que são `timestamp` porque algumas linhas trazem hora real; só a data vale meia-noite. Mesma validação de hora (até 23), minuto e segundo (até 59) e fração (até 6 dígitos) dos formatos existentes.
- **Datas e instantes no formato SAS.** Formato de `date` `sas_zero` (`DDMMMAAAA` e `DDMMMAAAA:00:00:00`, com fração de zeros opcional: `15JAN2020`, `15jan2020:00:00:00`): mês de três letras em português ou inglês, em qualquer caixa (`MAI`/`MAY`, `FEV`/`FEB`, `ABR`/`APR`, `AGO`/`AUG`, `SET`/`SEP`, `OUT`/`OCT`, `DEZ`/`DEC`), dia validado contra o mês, ano de 1000 a 9999; qualquer hora não zero é falha, nunca truncada. Formato de instante `sas` (`DDMMMAAAA:HH:MM:SS`, fração de segundo opcional, sem fuso) para `timestamp` e `timestamp_utc`, com hora até 23 e minuto e segundo até 59. Nos dois motores, com o mesmo resultado; entram em `DATE_FORMATS`, `TIMESTAMP_FORMATS` e na validação do contrato. `dmy_zero` já lia `DD/MM/AAAA HH:MM:SS` com hora zero e agora tem teste explícito de que qualquer hora não zero é falha (use `timestamp` com `dmy_hms` quando a fonte tiver hora).
- **`convert_with_specs`/`SpecLakeConverter`: `schema_version` no `_dataset.json` e erro por arquivo completo.** Quando o contrato do spec é tipado, o `_dataset.json` do dataset passa a trazer `schema_version` (2), inclusive numa rodada em que todos os arquivos foram pulados (saída gravada antes do carimbo); sem contrato tipado nada muda. O erro de cada arquivo em `ConvertResult.errors` traz todas as linhas da mensagem do motor, juntas em uma linha e cortadas em 600 caracteres (a coluna que falhou no cast aparece), e não só a primeira.
- **Números sem parte inteira e em notação científica; datas com hora zerada.**
  - `float64` e `decimal(p,s)` aceitam decimal sem parte inteira (`,64`, `-,5`, `+,25`, `,00`, e `.5` com ponto) e notação científica com o separador decimal da coluna (`2,99E-2`, `4,28E-02`, `1,5e3`, `1.5e3`), com `separador_decimal` declarado e no modo automático, nos dois motores. Não reabre a ambiguidade de milhar: `1,000` e `1.234` seguem ambíguos no modo automático. Em `decimal(p,s)` o valor só vale se couber exatamente nas casas de `s` (o expoente desloca os dígitos como texto, sem arredondar: `2,99E-2` falha em `decimal(18,2)` e vale em `decimal(18,4)`); expoente acima de 60 em módulo é falha. `E` sem expoente, `e5`, `1,2,3` e dois separadores são falha. `int32` e `int64` seguem sem notação científica nem fração não nula.
  - Formatos de `date` `ymd_zero` (`AAAA-MM-DD`, `AAAA-MM-DDT00:00:00` e `AAAA-MM-DD 00:00:00`, com fração de zeros opcional) e `dmy_zero` (`DD/MM/AAAA` e `DD/MM/AAAA 00:00:00`): a data só vale se hora, minuto e segundo forem todos zero; qualquer outra hora é falha, nunca truncada. Entram em `DATE_FORMATS` e na validação do contrato.
- **`DatasetSpec.contract` aceita uma função e o contrato tipado vale em todo leitor do spec.** `contract` é `DataContract`, uma função sem argumentos que devolve um (chamada uma vez por dataset em cada rodada de `convert_with_specs`, então o fetcher pode carregar o TOML sob demanda) ou `None`; `DatasetSpec.resolved_contract()` devolve o objeto. Uma função que falha ou devolve outro tipo vira um erro `dataset: contrato: ...` no `ConvertResult`, sem derrubar os outros datasets. O contrato segue as semânticas de `write_duckdb`/`write_polars` (casamento por `nome_na_fonte`, `colunas_extras`, rodapé `quantilica.schema_version` e `quantilica.contract.*`). Com contrato tipado, o leitor `polars` lê o CSV todo como texto (`infer_schema=False`), para não perder zeros à esquerda nem sentinelas antes do contrato; sem contrato tipado nada muda.
- **API pública de `lake_tipos` documentada.** `sql_clean`, `sql_parse`, `sql_type`, `polars_clean`, `polars_parse`, `match_columns`, `check_failures`, `cast_report` e `conform_polars` estão em `__all__` (`sql_type` e `cast_report` entraram agora) e o docstring do módulo as declara estáveis; um teste fixa a lista.
- **Formato de data `mmaaaa` e `aaaamm` documentado com os separadores.** `mmaaaa` lê `MM/AAAA`, `MM-AAAA` e `MM.AAAA` (mês de dois dígitos de 01 a 12, ano de 1000 a 9999) como o 1º dia do mês; `12/24`, `13/2024`, `00/2024` e `1/2024` são falha. `aaaamm` aceita `AAAAMM`, `AAAA-MM`, `AAAA/MM` e `AAAA.MM`. Os dois formatos valem nos dois motores (DuckDB e Polars) com o mesmo resultado e entram em `DATE_FORMATS` (validação do contrato e mensagem de erro).
- **Contrato de colunas tipado por dataset (TOML) e Parquet tipado no motor do lake.** `DataContract.from_toml(caminho_ou_texto)` e `to_toml()` leem e gravam um contrato com, por coluna: `nome` (padrão `^[a-z][a-z0-9_]*$`, até 63 caracteres), `nome_na_fonte` (sinônimos por era), `tipo` (`string`, `int32`, `int64`, `float64`, `decimal(p,s)`, `date`, `timestamp`, `timestamp_utc`, `bool`), `formato`, `sentinelas`, `verdadeiro`/`falso`, `separador_decimal`, `max_invalid_frac`, `obrigatoria`, `descricao`, `unidade` e `chave_cruzamento`; no `[dataset]`, `id`, `contract_version`, `colunas_extras` (`"erro"`, o padrão, ou `"manter_normalizada"`) e `max_invalid_frac` (padrão 0,001). A validação (`check_definition`, `ContratoInvalido`) confere nomes, tipos, `formato` obrigatório em `date`/`timestamp`, `verdadeiro`/`falso` em `bool`, duplicados e sinônimos que duas colunas disputam, com mensagens em português. Os contratos Python existentes (`Field(nome, pl.Int64)`) continuam funcionando sem mudança.
- **Parsers e casts nos dois motores (`quantilica.analytics.lake_tipos`).** `LakeWriter.write_duckdb(..., contract=)`, `write_polars(..., contract=)` e `write_member(..., contract=)` aceitam o contrato tipado e produzem o mesmo Parquet nos dois motores (mesmo esquema, mesmos valores): datas `dmy`, `ymd`, `aaaamm`, `mmm-aaaa` (meses em português, com ou sem acento) e `serial_excel`; instantes `iso` e `dmy_hms` com ou sem fuso; decimais com vírgula ou ponto e separador de milhar; inteiros; booleanos por listas; sentinelas por coluna. Colunas da fonte casam com `nome_na_fonte` sem diferenciar caixa, acento, espaços e pontuação; coluna não declarada é erro (ou texto normalizado, por `colunas_extras`); coluna declarada que falta na fonte vira nula do tipo do contrato e é listada no rodapé (`quantilica.missing_columns`). Falha de cast acima de `max_invalid_frac` por coluna levanta `LakeError` com a coluna, a contagem e até 5 exemplos; abaixo, o valor vira nulo e a contagem vai para `quantilica.cast_nulls` (também no caminho Polars). `conform_polars()` aplica o contrato a um DataFrame/LazyFrame avulso.
- **Opções únicas do Parquet (`parquet_options()`).** Todos os pontos de escrita do lake (DuckDB e Polars) usam zstd nível 3, estatísticas e dicionário ligados e row groups de 122.880 linhas (escolha apoiada em `benchmarks/parquet_options.py`). O texto sai `string` e não `large_string` (o Polars grava `large_string` no `ARROW:schema` do rodapé), e o tipo dicionário sai como o tipo do valor.
- Rodapé: `quantilica.schema_version` (= 2) nos Parquets escritos a partir de um contrato tipado. `quantilica.contract.version` continua a chave da versão do contrato, e mudá-la reconverte o dataset.
- **Contrato tipado: correções da revisão.**
  - Milhar × decimal: sem `separador_decimal`, um valor com um único separador seguido de exatamente três dígitos e parte inteira `[1-9]\d{0,2}` (`1,000`, `15.000`, `1.234`) é ambíguo e conta como falha de cast em inteiro, float e decimal, nos dois motores; `0.123`, `1.234.567` e `1.234,56` seguem como antes. A mensagem de falha manda declarar `separador_decimal`. Em inteiro, `15,0` e `15.00` valem (um ou dois zeros), `15,000` não.
  - Idempotência: o rodapé grava `quantilica.contract.sha256` (`DataContract.sha256()`: `h1:` e o SHA-256 de um JSON canônico só com o que muda os dados, ou seja, id, `colunas_extras`, `max_invalid_frac` e, por coluna, nome, `nome_na_fonte`, tipo normalizado, formato, sentinelas, `verdadeiro`/`falso`, `separador_decimal`, `max_invalid_frac` e `obrigatoria`; `descricao`, `unidade`, `chave_cruzamento` e a ordem das chaves do TOML não entram); uma escrita só é pulada se o arquivo (ou o membro, em arquivo agrupado) tem `quantilica.schema_version` = 2, o mesmo id e o mesmo SHA-256, além da versão. Um contrato editado sem subir a versão reconverte. `origin_matches`, `is_current_member` e `member_matches` aceitam `contract=`.
  - Relatório de cast: `quantilica.cast_report` (`{coluna: {"falhas", "tentados", "limite"}}`) no arquivo e, nos arquivos agrupados, na entrada de cada membro (com `cast_nulls` e `missing_columns`). `GroupMember` aceita `contract`, `cast_nulls`, `cast_report` e `missing_columns`; `write_group` e `write_member` só carimbam `schema_version`, id e SHA-256 do contrato quando todos os membros do arquivo são tipados pelo mesmo contrato, e recusam a mistura com `LakeError`. `lake audit` (`cast_nulls_alto`) lê o `cast_report` (denominador: valores tentados; limite: o do contrato) em arquivos e em membros, e cai no `cast_nulls` sobre as linhas, com o limite global, quando não há relatório; as colunas ausentes dos membros aparecem como nota.
  - Cast direto de colunas já tipadas: número para `decimal(p,s)` confere a ida e volta e o estouro (falha contada, nunca `ComputeError`); `inf`/`nan` e resultados não finitos (`1e400`) em `float64`/`decimal` são falha nos dois motores; `Datetime` com hora para `date`, nanossegundos para `timestamp[us]` e `Datetime` com fuso para `timestamp` sem fuso são falha (use `timestamp_utc`); float para `string` é falha (um código que chegou como `1.0`).
  - Datas e instantes: hora até 23 e segundo até 59; fuso com horas até 14 e minutos até 59; fração de segundo com até 6 dígitos; ano de 1000 a 9999 em `dmy`, `ymd`, `aaaamm` e `mmm-aaaa`; `serial_excel` recusa `45.000` (ambíguo); `mmm-aaaa` exige a palavra inteira como mês (`Outros 2024`, `Marketing-2024` e `Junh-2024` são falha).
  - Nomes: a chave de casamento (`fold_name`, `chave_de_casamento`) escreve `%`, `$`, `°`, `º` e `ª` (`pct`, `cifrao`, `o`, `o`, `a`; `R$` e `RS` não colidem), então `Valor (%)` não casa com `Valor`; colunas extras mantidas usam `normalizar_nome` (prefixo `col_` para nome que começa por dígito e truncagem em 63); nomes que começam por `quantidade_`, `total_`, `numero_de_`, `percentual_` ou `valor_` não são tratados como identificador na auditoria, e `data_hora` é aceito como instante.
  - Escrita de membro: `write_member` aceita contrato editado (mesmo id, outro SHA-256) sem erro: os membros desatualizados são refeitos nas próprias chamadas e o arquivo só recebe `schema_version` e SHA-256 quando todos concordam de novo. Mistura de membros tipados e sem tipo, ou de contratos com ids diferentes, continua erro com mensagem que diz o que fazer; com `LakeWriter(force=True)` os outros membros saem do arquivo (aviso no log) e ele é reescrito só com o membro atual.
  - Inteiro com `separador_decimal` declarado volta a aceitar qualquer sequência de zeros na fração (`1,000` com `,` é 1); só o modo automático limita a um ou dois zeros. Fração de segundo com 7 a 9 dígitos vale quando os dígitos além do 6º são zeros (`.1234560`); senão é falha, e a mensagem cita a precisão de microssegundos.
  - `lake audit` não aborta com rodapé adulterado (`rows` não numérico ou infinito conta 0). `normalizar_nome` escreve `%`, `$`, `°`, `º` e `ª` como a chave de casamento (`Taxa (%)` dá `taxa_pct`), divergindo de propósito do motor sem contrato, que não muda.
  - Atenção ao migrar contratos: datas com ano abaixo de 1000 (`0001-01-01`, usadas como "sem data") e hora `24:00` agora são falha; declare esses valores em `sentinelas` quando existirem na fonte.
- **`quantilica.analytics.lake_nomes`: normalizador de nomes de coluna, glossário conformado e verificação de nomes.** Módulo só de texto (não lê dados nem importa o motor) para o padrão de nomes do lake, `^[a-z][a-z0-9_]*$` com no máximo 63 caracteres.
  - `normalizar_nome(texto)` e `normalizar_nomes_unicos(lista)`: NFKD para ASCII, minúsculas, sequências fora de `[0-9a-z]` viram `_`, sem `_` nas pontas, `col` para o que não deixa nada, prefixo `col_` para o que começaria por dígito e truncagem em 63 caracteres entre palavras (no último `_` que deixe ao menos 16 caracteres). Repetidos ganham `_2`, `_3`... dentro do limite. Para cabeçalhos que não começam por dígito e cabem em 63 caracteres o resultado é o do normalizador interno do motor.
  - `chave_de_casamento(texto)`: chave sem caixa, acento, espaço nem pontuação, para casar o nome da fonte com o do contrato (`"Código do Município"`, `CODIGO_DO_MUNICIPIO` e `codigoDoMunicipio` dão a mesma chave).
  - `GLOSSARIO`: nome conformado de conceitos transversais (`ano`, `mes`, `competencia`, `sigla_uf`, `codigo_uf`, `codigo_municipio_ibge`, `nome_municipio`, `cnpj`, `cnpj_basico`, `cpf`, `cep`, `latitude`, `longitude`, `valor`; mais `sexo`, `codigo_pais`, `nome_pais` e `nome_uf` como propostos), cada um com tipo, comprimento, descrição e os nomes que as fontes usam hoje para o mesmo conceito. `sugerir_nome_glossario(nome_da_fonte)` devolve os candidatos (todos, quando um sinônimo serve a mais de um conceito, como `Estado` ou `pais`), primeiro o casamento exato e, na falta dele, o aproximado sem prefixo críptico (`co_`, `sg_`...) nem qualificador (`uf_emp` dá `sigla_uf`).
  - `verificar_nome(nome)`: lista de problemas, com erro (vazio, acento, maiúscula, caractere inválido, dígito inicial, mais de 63 caracteres, nome reservado mal usado, sinônimo de um só nome do glossário) e aviso (prefixos de fonte `co_`, `nu_`, `tp_`, `sg_`, `no_`, `ds_`, `nr_`, `cd_`...). `tipo_esperado_pelo_glossario(nome)` e `tipos_logicos_esperados(nome)` dão o tipo que o nome pede (`cnpj`, `cep` e `codigo_*` são texto; `ano` e `mes`, `int32`; `data_*`, data; `geom_wkb`, binário).
- **`lake_audit(checks_de_colunas=True)`: conferência de nomes e tipos das colunas pelos rodapés.** Cinco categorias novas, lidas só do esquema Arrow e dos metadados `quantilica.*` de cada Parquet (nenhum dado é lido):
  - `nome_coluna`: nome fora do padrão (ver acima), um achado por dataset e coluna. Avisos de nome não reprovam e saem somados numa nota.
  - `tipo_proibido`: coluna `null`, `large_string` ou `dictionary`, ou com tipo que contradiz o nome (`cnpj` inteiro, `codigo_*` numérico, `ano` `int64`, `data_*` texto).
  - `tipo_instavel`: a mesma coluna com tipos Arrow diferentes entre arquivos do dataset (`string` e `large_string` não contam aqui: o `large_string` já é `tipo_proibido`).
  - `cast_nulls_alto`: `quantilica.cast_nulls` acima de `cast_nulls_max_frac` (padrão 0,001) das linhas do arquivo; um achado por coluna, com o pior arquivo.
  - `schema_version_ausente`: Parquet sem `quantilica.schema_version` no rodapé. É informativo: aparece no relatório, mas não reprova a auditoria (`report.ok`) nem o resultado de publicação da fonte (`AuditReport.ok` ignora as categorias de `INFORMATIVE_CATEGORIES`).
  - O padrão é `checks_de_colunas=False`: um lake ainda não reconstruído com colunas tipadas reprovaria em massa. Ligue por fonte (`sources=[...]`) conforme cada uma migra. O relatório traz `checks["colunas"]` (`ok` ou `desligada`).

## [0.21.0] - 2026-12-15

### Adicionado

- **`lake_build`: ganchos opcionais do conversor `build_units()` e `build_unit_of(dataset_id)`.** O `datasets()` de um conversor pode listar saídas finas que uma só chamada de `convert` grava juntas (um grupo e as suas variantes, uma coleção e as suas tabelas). Sem o gancho, o build planeja uma tarefa por id do `datasets()`, e cada uma das variantes refaz o trabalho do grupo (escreve duas vezes com `force`, disputa a mesma pasta, infla os contadores e piora a ordem pelo tamanho). Agora:
  - `build_units() -> list[str]` devolve os ids que o build converte, um por tarefa (cada tarefa chama `convert(..., datasets=[unidade])`). Sem o gancho vale o `datasets()`, como sempre.
  - `build_unit_of(dataset_id) -> str` devolve a unidade que grava um dataset. `datasets=["<id fino>"]` (a opção `--datasets` do build) planeja a unidade certa, uma só tarefa por mais ids de uma mesma unidade que se peça; um id que já é unidade fica como está, sem consultar o conversor. Sem o gancho, o id vale por si.
  - Id pedido em `datasets` que não vira tarefa em nenhuma fonte considerada sai num aviso do log (antes o build planejava zero tarefas em silêncio). Erro no `build_unit_of` aparece como fonte com falha (`failed_sources`).
  - Nenhum conversor existente muda: os dois ganchos são opcionais. Compatibilidade para trás: um fetcher que declara os ganchos continua funcionando sob um `quantilica-analytics` anterior a esta versão, que só lê `datasets()` (planeja uma tarefa por dataset fino, como antes); as tarefas por unidade valem a partir desta versão.

## [0.20.0] - 2026-12-14

### Adicionado

- `DatasetSpec.parallel` (padrão `True`): com `False`, o conversor por especificação lê o CSV com uma só thread (`LakeWriter.write_duckdb(parallel=False)`), o que o DuckDB exige para campo entre aspas com quebra de linha. Antes só quem chamava o `write_duckdb` direto podia pedir isso.
- **Saneamento de geometria inválida no helper WKB: `extract_wkb_and_bbox(..., make_valid=True)` e `sanitize_geometry()`.** Bases cadastrais e de limites trazem polígonos com auto-interseção ("gravata borboleta"), anel aberto, buraco que sai do contorno e multipolígonos com partes sobrepostas, que bancos espaciais e funções de área ou interseção rejeitam. Com `make_valid=True`, cada geometria é saneada depois da reprojeção, no estilo do `ST_MakeValid`, e o DataFrame ganha duas colunas: `geom_status` (`valida`, `reparada`, `vazia`, `ausente` ou `irreparavel`) e `geom_wkb_original` (o WKB da fonte, só nas feições `reparada` e `irreparavel`, para o dado original continuar recuperável). `geom_wkb` e as colunas de bbox descrevem a geometria final e ficam nulos quando não há geometria utilizável. Por padrão (`make_valid=False`) nada muda: mesmas colunas, mesmos bytes.
  - O reparo usa o `make_valid` do `shapely` (GEOS) com o método `structure` e sem manter o que colapsa, o equivalente de `ST_MakeValid(geom, 'method=structure keepcollapsed=false')` do PostGIS. É o método que mantém a área: o `linework` (padrão do `ST_MakeValid`) perde a sobreposição de duas partes de um multipolígono (dois quadrados de área 4 sobrepostos numa área 1 dão 6, não 7) e transforma em polígono avulso o buraco que sai do contorno. A bowtie vira um multipolígono de dois triângulos; um polígono pode virar multipolígono; o que colapsa (um espinho do anel, uma parte sem área) é descartado, e o resultado mantém a dimensão da entrada.
  - Um anel aberto é fechado e buracos vazios saem (`reparada`); geometria sem coordenadas é `vazia`; geometria nula ou sem `coordinates` é `ausente`; tipo não suportado, coordenadas que não são números (texto, nulo e booleano, inclusive misturado a números, que o numpy leria como 1 e 0) ou não são finitas (NaN ou infinito em qualquer posição), anel com menos de 4 pontos, contorno vazio com buracos não vazios e geometria que colapsa por inteiro são `irreparavel` (sem WKB nem bbox, com o WKB original quando ele pode ser montado; numa `GeometryCollection`, pelo `shapely`). Nenhum caso levanta erro, e o resumo do saneamento sai no log (`warning` se houver feição irreparável). Coordenadas `Decimal` e numpy são lidas como números; só X e Y valem (Z e M são descartados antes de qualquer verificação, como no `geometry_to_wkb`).
  - `sanitize_geometry(geom)` faz o mesmo para uma geometria GeoJSON e devolve `SanitizedGeometry(status, wkb, original_wkb, bbox)`; `geometry_to_wkb(geom, make_valid=True)` devolve só o WKB saneado. Novas constantes: `GEOMETRY_STATUS_COLUMN`, `GEOMETRY_ORIGINAL_WKB_COLUMN` e `GEOMETRY_STATUSES` (os valores de cada status estão em `quantilica.analytics.geo`).
  - Exige o `shapely` (>= 2.1, com GEOS >= 3.10), que passa a constar do extra `geo`; sem ele, ou com um mais velho, `make_valid=True` levanta `ImportError` dizendo o que instalar ou atualizar, qualquer que seja o dado. Uma propriedade da fonte chamada `geom_status` ou `geom_wkb_original` levanta `ValueError` em vez de ser sobrescrita em silêncio. O WKB não carrega SRID: o CRS da coluna é o `target_epsg` pedido.

### Corrigido

- `mun_6_to_7` devolve o código oficial do IBGE também para os 9 municípios cujo dígito verificador foge do Módulo 10 (`IBGE_DV_EXCEPTIONS`, de `2201919` a `5203962`). Antes calculava o Módulo 10 e errava esses 9 (`220191` dava `2201911`, e o código oficial é `2201919`), o que quebrava o cruzamento de bases de 6 dígitos, como as do DATASUS, com as de 7. Agora o resultado de `mun_6_to_7` confere com `get_dim_geo()` nos 5.571 municípios. `calc_ibge_dv` segue calculando o Módulo 10 puro.
- `extract_wkb_and_bbox` falhava com `ComputeError ... could not append value ... of type: binary` quando as primeiras 100 feições não tinham geometria e uma posterior tinha: o Polars inferia `geom_wkb` das primeiras linhas. As colunas de geometria (`geom_wkb`, bbox) agora têm o tipo declarado (`Binary` e `Float64`). Efeito colateral: quando todas as feições têm geometria nula, essas colunas deixam de ser `Null` e passam a `Binary` e `Float64`.

## [0.19.0] - 2026-12-13

### Alterado

- **`LakeWriter.write_group` e `write_member` escrevem os membros em ordem, sem `ORDER BY` global, quando o `sort_by` é constante por membro.** Os membros de um grupo chegam agrupados pelas colunas de membro (`uf`, `parte`...) e por `_origem`, que valem uma coisa só em cada membro; o `sort_by` usual (`[*colunas, "_origem"]`) só ordena os membros entre si. Quando toda coluna do `sort_by` é coluna de membro ou `_origem`, e os membros podem ser lidos um depois do outro, o arquivo sai da leitura deles na ordem desses valores, em vez de ordenar todas as linhas: menos CPU (13% a 24% no `write_group` de períodos de 1 a 53 milhões de linhas) e memória na ordem de uma varredura, não do grupo (com `QUANTILICA_DUCKDB_MEMORY=4GB` o pico do processo cai de 4,4 GB para 2,6 GB num período de 53 milhões de linhas e de 4,1 GB para 1,6 GB num de 5,9 milhões). O relógio acompanha a CPU com 2 threads (5 a 18% menos) e fica igual, dentro de uns 5%, com 4 e 8 threads: a leitura em ordem paraleliza menos que o sort, e a economia está na CPU e na memória. Vale quando todos os membros são novos ou reescritos e quando o arquivo existente mantém todos os seus membros, juntos na ordem, com membros novos antes ou depois deles (o `write_member` de um membro que fica depois, ou antes, de todos os outros). A ordem do arquivo gravado é conferida lendo só `_origem`; se não for a esperada, a escrita é refeita com o `ORDER BY` de antes (aviso no log). Com membros mantidos entre os novos, um membro trocado ou um `sort_by` com coluna de dado, nada muda.
  - Ordem: a mesma do `ORDER BY` nos valores do `sort_by` (a conferência pós-escrita garante que os membros vêm um depois do outro na ordem esperada); os empates entre membros (um `sort_by` sem `_origem`) saem pela chave do membro. A ordem das linhas dentro de um membro não é contrato (na prática é a da fonte, mas não é conferida; o `ORDER BY` também não a fixava). Conteúdo, nomes e tipos das colunas, ordem das colunas e rodapé não mudam.
  - Esquema Parquet: o `write_member` passa a gravar `REQUIRED` as colunas sem nenhum nulo no arquivo, como o `write_group` já fazia, quando escreve sem o sort; com o `ORDER BY` (membro trocado ou no meio) continua tudo `OPTIONAL`. Uma coluna com algum nulo é `OPTIONAL` nos dois caminhos. Leitores que unem arquivos por nome não são afetados; quem compara o esquema Parquet byte a byte vê a diferença.

### Corrigido

- `Out of Memory Error: could not allocate block of size 256.0 KiB` do `write_member` com `QUANTILICA_DUCKDB_MEMORY=4GB`: o `ORDER BY` sobre o arquivo inteiro (uns 6 milhões de linhas por 36 colunas) estourava o limite do DuckDB mesmo com spill (o sort falha de modo irregular: com 3 GB e com 6 GB passava e com 4 GB não). É o caminho que um conversor segue quando o período é recusado por esquema (um membro sem uma coluna dos outros) e escreve membro a membro. **Corrigido só quando o arquivo não existe ou os membros entram em ordem** (cada escrita lê o arquivo como está e acrescenta o membro novo, sem sort). Um membro que **substitui** outro (`write_member` de uma origem já no arquivo, ou `write_group` com membro trocado e outros mantidos) e um membro que entra no meio dos mantidos ainda caem no `ORDER BY` e podem estourar o limite num arquivo grande.
- `lake_build`: as tarefas não começavam da maior para a menor. Todas as tarefas de uma fonte recebiam o tamanho da pasta da fonte inteira, então os datasets de uma fonte com muitos datasets (a do DATASUS tem uns 100) empatavam e saíam na ordem em que o conversor os lista (alfabética), e o maior só começava depois de horas. Agora cada dataset pesa a sua pasta (`<fonte>/<dataset>`); os que não têm pasta própria dividem igualmente o resto da fonte, e sem nenhuma pasta própria vale a ordem do conversor, como antes. As tarefas saem da maior para a menor (LPT) entre todas as fontes; a verificação de disco continua somando o tamanho de cada fonte uma vez.

## [0.18.2] - 2026-12-12

### Corrigido

- **Pisos das dependências por versão do Python.** Vários pisos declarados não instalavam em instalação no piso: `pyarrow>=15.0.0` não tem roda para o Python 3.13 (a primeira é a 18.0.0; para o 3.14, a 22.0.0), `pandas>=2.0` não tem roda para o 3.12 (2.1.1; 2.2.3 para o 3.13 e 2.3.3 para o 3.14) e, no extra `geo`, `pyproj>=3.6` não tem roda para o 3.12 (3.6.1; 3.7.0 para o 3.13 e 3.7.2 para o 3.14) nem `pyogrio>=0.9` para o 3.13 (0.10.0; 0.12.0 para o 3.14). Sem roda, o `uv` tentava compilar e falhava. As dependências e o grupo `dev` passam a declarar o piso de cada Python com marcadores de ambiente.
- **Pisos de `polars` e `duckdb` que a suíte não suportava.** `polars>=1.0.0` sobe para `>=1.30.0`: a gravação do Parquet usa o argumento `metadata=` (`write_parquet` e `sink_parquet`), que só existe a partir da 1.30. `duckdb>=1.2.0` sobe para `>=2.0.0`: a normalização de coluna nula e de `TIMESTAMP_NS` ao gravar um grupo (`write_group`) só dá o tipo certo no DuckDB 2; no 1.x o membro com coluna nula era recusado por tipo divergente (`INTEGER` contra `BIGINT`). A suíte (749 testes) passa nos pisos em 3.12, 3.13 e 3.14. O workflow de testes ganha o job do piso (`piso: informative`).

## [0.18.1] - 2026-12-07

### Corrigido

- `LakeWriter.session()`: quando uma chamada dentro da sessão faz spill em disco, a chamada seguinte com outro diretório temporário recebia `Not implemented Error: Cannot switch temporary directory after the current one has been used` no DuckDB (`2.0.0`), descartava a conexão e deixava grupos alternados com erro. `_DuckSession._prepare` agora reabre a conexão com o novo diretório temporário quando `SET temp_directory` levanta `duckdb.NotImplementedException`, preservando o reuso da conexão nas chamadas sem spill.
- Lake: o descarte de colunas colidentes com a chave de partição em arquivos agrupados legados (`write_member` e `write_group`) agora mapeia as colunas físicas do Parquet pelo esquema do arquivo até os nomes deduplicados pelo DuckDB (`Ano_1`, etc.) e seleciona explicitamente as colunas mantidas em vez de usar `* EXCLUDE (...)`, evitando erro de entrada duplicada e sobra de colunas renomeadas quando há mais de uma coluna colidente no mesmo arquivo.

## [0.18.0] - 2026-12-04

### Adicionado

- Lake: revisão do conversor na decisão de pular, opcional e sem efeito por padrão. `LakeWriter(converter_revision=N)` grava a revisão (um inteiro que o conversor sobe quando muda o que escreve) em cada Parquet (`quantilica.converter_revision`; no campo `converter_revision` da entrada de um membro agrupado, que `compact_members` também copia do rodapé de cada arquivo, pela menor revisão da chave) e `if_converter_older=True` faz toda decisão de pular (`is_current`, `is_current_member`, `is_current_group`, `origin_recorded`, `origin_complete` e as próprias escritas) tratar como desatualizada a saída gravada com revisão menor, mesmo com o mesmo `sha256`, layout e contrato. Sem revisão gravada vale 0; revisão igual ou maior é atual. Com `if_converter_older=None` (o padrão) o escritor lê `QUANTILICA_IF_CONVERTER_OLDER`, que é como `lake build` (que a define ou remove em cada processo de tarefa conforme `if_converter_older`, sem herdar o valor exportado no pai) e o `convert --if-converter-older` do `quantilica-cli` chegam ao escritor que o conversor cria. A semântica de `origin_complete(raw, converter=tag)` não muda. `origin_matches` e `member_matches` aceitam `min_converter_revision`.
- `LakeWriter.prune_outputs(keep_origins, *, scope=None, dry_run=True, lock_timeout=None)`: primitiva única para remover as saídas cujo arquivo bruto deixou de valer. O conversor passa o conjunto vigente completo (nomes dos brutos, como `quantilica.origin_file` os grava) de um dataset que enumerou por inteiro, e saem os Parquets do mesmo `source_id`/`dataset_id` que citam só origens fora dele, sob `dataset_lock` e usando o índice de rodapés. Por padrão só lista (`dry_run=True`); devolve `PrunedOutput(path, origins, removed)`. Nunca se deriva o conjunto da presença do bruto (o bruto é acervo); arquivo agrupado só sai se nenhum membro é mantido e todos citam uma origem (um membro sem `origin_file` mantém o arquivo); conjunto vazio com `dry_run=False` é recusado; `scope={"ano": 2020}` limita as partições examinadas. O lock fica reentrante na mesma thread: `quantilica.analytics.lake.dataset_lock` (que passa a envolver o do `quantilica-core`, com `timeout` opcional) deixa uma chamada de escrita ou de `prune_outputs` dentro de um `with dataset_lock(dir)` do mesmo módulo em vez de travar nela mesma. Quem segura o `dataset_lock` do `quantilica-core` (não reentrante) e chama `prune_outputs` espera por si mesmo: chame fora do bloco ou passe `lock_timeout=<segundos>`, que vira `LakeError` em vez de travar.
- `ConvertResult.warnings`, para o conversor relatar o que não é erro (uma saída removida, por exemplo).
- `lake_build(..., if_converter_older=True)`, `SpecLakeConverter(..., revision=N)` com `convert(..., if_converter_older=...)` e `convert_with_specs(..., converter_revision=, if_converter_older=)`.

## [0.17.0] - 2026-12-04

### Corrigido

- Lake: uma coluna de dados com o nome de uma chave de partição, sem distinguir maiúsculas (`Ano`, `ANO` ou `Mes` sob `ano=` e `mes=`), perdia os valores do arquivo. O DuckDB compara nomes de coluna sem distinção de caixa, então com `hive_partitioning` o valor da pasta substituía a coluna: `Ano` = 2019 e 2020 em `ano=2021/` voltava como 2021 e 2021, e uma faixa como `2007/2008` virava 2007. O escritor só descartava a coluna de nome idêntico à chave, mesmo quando os valores diferiam. A regra agora é a mesma em todos os caminhos de escrita (`write_duckdb`, `write_polars`, `write_member` e `write_group`, a partir de DataFrame, LazyFrame, Parquet e `DuckSource`) e não depende dos valores quando o nome só difere na caixa, para que todos os arquivos de um dataset tenham o mesmo esquema:
  - uma coluna que difere da chave só na caixa (`Ano`, `ANO`; um espaço nas pontas, como em ` Ano`, é outro nome para o DuckDB e a coluna fica como está) é **sempre renomeada** para `<nome em minúsculas>_dado` (`ano_dado`), tenha ou não os valores da partição; com várias, os nomes são numerados na ordem dos nomes originais (`ANO` dá `ano_dado` e `Ano` dá `ano_dado_2`), e um nome já em uso na tabela pula para o próximo número. A numeração é por arquivo: `ano_dado` pode ser `ANO` num arquivo e `Ano` noutro (a nota do rodapé diz qual);
  - uma coluna com o nome exato da chave (`ano`) sai quando repete a partição em todas as linhas e é renomeada do mesmo modo, com aviso no log (coluna, partição e linhas que diferem), quando alguma linha difere; antes era descartada em silêncio. A comparação segue o tipo da partição: numérico para tipos numéricos (`2016.0` e `02016` valem 2016) e para uma coluna numérica contra uma partição de texto cujo valor é um número (`1` contra `mes=01`), texto aparado e exato para o resto (`"007"` difere de `"7"`), booleano sem distinção de caixa, e texto vazio e NaN contam como nulo. Tipos que não se comparam (binário, duração, listas e estruturas) contam como diferentes, e a conversão nunca interrompe a escrita;
  - só a coluna de nome exato é lida para comparar, em uma consulta agregada (um LazyFrame é avaliado uma segunda vez, em streaming, só para ela); sem coluna de nome exato nada é lido a mais;
  - os nomes renomeados ficam no rodapé do Parquet (`quantilica.partition_renamed`, `{"Ano": {"to": "ano_dado", "partition": "ano"}}`) e, em arquivos agrupados, no campo `partition_renamed` do membro em `quantilica.members`; o rodapé é refeito a partir dos membros que o arquivo mantém;
  - em `write_group`, a decisão vale para o grupo: se algum membro renomeia, os outros membros e as linhas mantidas do arquivo existente ganham a coluna com nulos (antes, `_check_same_schema` recusava a escrita), e uma coluna que só vinha de membros que saíram sai com eles. Uma entrada de `schema` que difere da chave só na caixa é declarada com o nome renomeado, e uma coluna renomeada que os membros trazem com tipos diferentes vai para o mais largo (inteiros) ou para `VARCHAR` (`2019` ao lado de `2019/2020`), com a volta do cast conferida como em qualquer outro cast do grupo.
  - `write_member` e `write_group` descartam do arquivo agrupado existente as colunas que colidem com uma chave (um arquivo de antes da regra, com `Ano` sob `ano=`), em vez de manter para sempre uma coluna nula ou recusar a escrita; o aviso no log lista as colunas, e os valores antigos delas não são carregados, então a matéria-prima precisa ser lida de novo para recuperá-los.
  - Uma coluna renomeada não recebe o tipo do contrato; campos do contrato com a caixa da chave deixam de ser exigidos como colunas.
- Lake: um membro agrupado cuja coluna de dados difere de uma coluna de membro só na caixa (`UF` ao lado de `uf`) fazia o DuckDB gravar `uf_1`; agora é um `LakeError` (a coluna de nome exato continua cedendo ao valor do membro). Recusa em vez de renomear porque as colunas de membro são metadados do chamador e uma segunda coluna com nome derivado deles seria um esquema que ninguém declarou.
- `duckdb_view_sql` passa a ler com `union_by_name = true`: antes a visão tomava o esquema do primeiro arquivo e escondia as colunas que só outros arquivos têm (a de um dataset com esquema que evoluiu, ou a renomeada acima). O custo é ler o rodapé de cada arquivo ao consultar a visão (centenas de milissegundos nos datasets maiores).
- `check_dataset` compara os nomes sem distinção de caixa: um arquivo com `Ano` sob `ano=` é acusado como coluna que colide com a chave, o erro `duckdb: partition 'ano' is None` nomeia a coluna e o arquivo que o causam, e colunas dos arquivos que a visão do DuckDB não mostra são listadas.
- **Lakes com colunas assim precisam ser reconstruídos** para que a coluna volte a trazer os valores do arquivo: os Parquets já gravados guardam a coluna, mas os leitores a substituem pela partição.

## [0.16.1] - 2026-12-03

### Corrigido

- `lake_audit`: `versao_duplicada` não acusa mais o bruto que alimenta membros de Parquets agrupados em várias partições. Um arquivo que entra como membro de um grupo por valor achado nas linhas (um `nivel=` por nível territorial, por exemplo) deixa o mesmo membro em vários arquivos agrupados, e a checagem os contava como cópias. O membro já registra as saídas declaradas (`outputs`, em `quantilica.members`, a partir de `origin_outputs` de `write_member`), e agora a checagem as confere como faz para Parquets não agrupados: a saída de um membro é o seu grupo (partições e chave do grupo, como `output_id`), precisa estar entre as declaradas e aparece no máximo uma vez por cópia do bruto. Um membro em grupo que ele não declara, ou o mesmo grupo em dois arquivos, continua sendo `versao_duplicada`; sem declaração, vale a regra anterior.

## [0.16.0] - 2026-11-30

### Adicionado

- `LakeWriter.session()`: dentro de `with writer.session():` as chamadas que usam DuckDB (`write_group`, `write_member`, `write_duckdb`) compartilham uma só conexão, aberta na primeira chamada e fechada ao fim do bloco. Abrir uma conexão leva de 10 a 35 ms, quase o tempo de converter um grupo pequeno, e uma conversão com uma centena de grupos pagava isso uma centena de vezes. Cada chamada recebe um cursor da conexão, então as tabelas e visões que cria somem com ela, o diretório temporário é o da chamada e `QUANTILICA_DUCKDB_MEMORY` e `QUANTILICA_DUCKDB_THREADS` são relidos a cada chamada (a conexão é reaberta se mudarem). Uma chamada que levanta exceção descarta a conexão e a próxima abre outra. A gravação e a publicação de cada grupo (Parquet em disco, `fsync`, troca atômica sob o lock do dataset) não mudam, e as chamadas fora de `session()` continuam abrindo uma conexão cada, como antes. Sessões aninhadas reaproveitam a externa, threads se revezam e um processo filho (`fork`) não usa a conexão do pai. Num teste com 100 grupos pequenos, de 20 ms para 5 ms por grupo.
- `benchmarks/write_group.py`: microbenchmark do custo fixo de `write_group` (`--mode call|session`, `--profile` mostra conexão, `fsync` e `_stage_member`). Fora da suíte de testes.

### Alterado

- `convert_with_specs` (e `SpecLakeConverter.convert`) abre uma sessão por dataset: todos os arquivos de um dataset passam por uma só conexão DuckDB.
- O `_dataset.json` não é mais regravado quando o conteúdo é igual ao do disco. Antes, toda escrita (`write_polars`, `write_duckdb`, `write_member`, `write_group`) criava um temporário, fazia `fsync` e renomeava o mesmo texto; o `fsync` do Parquet, que dá a durabilidade, continua um por arquivo publicado.

### Corrigido

- README: instalação pelo índice próprio (`uv add quantilica-analytics --index https://index.quantilica.com/simple/`; o pacote não está no PyPI), módulos conferidos contra o código (a menção à integração do leitor com `LocalStorage` não correspondia a nada no pacote; entram os módulos de lake, `dbf`, `fixed_width` e `geo`) e o exemplo de uso reescrito (`to_parquet` recebe o DataFrame, não o manifesto) e executado.
- `tests/test_lake_build.py`: o arquivo de estado do build é escolhido com `sorted()` e asserção de unicidade, não o primeiro que o `glob` devolver.

## [0.15.3] - 2026-11-24

### Corrigido

- `lake_audit`: `versao_duplicada` não acusa mais o bruto que gera várias saídas e as declara. Um arquivo que vira um Parquet por valor achado nas linhas (um `contrato=` por contrato, nos derivativos agropecuários da B3; um `ano=` por ano das linhas) deixa a mesma origem em várias partições, e a checagem a contava como cópias. O rodapé já registra as saídas declaradas (`quantilica.origin_outputs`, desde 0.15.0), e agora a checagem as confere uma a uma: cada Parquet precisa ser uma das saídas declaradas (partições e chave, como `output_id`) e cada saída aparece no máximo uma vez por cópia do bruto. Um Parquet em partição não declarada, ou a mesma saída em dois arquivos, continua sendo `versao_duplicada`; sem declaração em algum rodapé do grupo, vale a regra anterior.

## [0.15.2] - 2026-11-24

### Alterado

- Docstrings de `quantilica.analytics.lake_publish` e de `lake_audit` descrevem o marcador de atualização, o manifesto do build e o arquivo de estado como recursos genéricos de biblioteca, sem citar outro pacote nem uma forma específica de publicar o lake. Só textos: a API e o comportamento não mudam.

## [0.15.1] - 2026-11-19

### Corrigido

- `LakeWriter` (conexão DuckDB interna): `QUANTILICA_DUCKDB_MEMORY` e `QUANTILICA_DUCKDB_THREADS` passam a ser validados antes de abrir a conexão, com a mesma regra e as mesmas mensagens do `quantilica-sql`. Memória precisa ser tamanho com unidade (`64GB`, `512MiB`, `80%`) e threads, inteiro >= 1 (ASCII); valor inválido levanta `LakeError` com o nome da variável, em vez de montar `SET memory_limit` com texto livre ou deixar um `ValueError` cru subir de `int()`. Variável ausente ou em branco mantém o padrão do DuckDB. Nova função pública `quantilica.analytics.lake.duckdb_env_settings`.

## [0.15.0] - 2026-11-19

### Adicionado

- `member_stats: bool = False` em `LakeWriter.write_group` e `is_current_group`: com a opção, cada membro escrito na rodada registra em sua entrada de `quantilica.members` o campo `null_counts`, `{coluna: n}` com os nulos exatos de cada coluna de dados **que o próprio membro trazia**, contados no Parquet temporário do membro antes de a união do esquema (ou `schema=`) preencher com nulos as colunas que lhe faltam. Coluna ausente do membro não aparece no dicionário (distingue "coluna não existia" de "coluna presente e toda nula"); colunas de membro (`mes`, `uf`...), `_origem` e chaves de partição ficam de fora; um membro de 0 linhas traz `0` em cada coluna que tinha. O cálculo é uma agregação do DuckDB sobre o Parquet temporário (nada é coletado em memória). Membro mantido leva a entrada antiga intacta, `null_counts` inclusive; com a opção, um membro mantido cuja entrada não tem `null_counts` é tratado como desatualizado e reescrito (`is_current_group` passa a dar falso), para que o arquivo gravado com a opção nunca misture entradas com e sem a estatística (os membros preservados por `prune=False`, que não estão na lista, são a exceção). Desligada (padrão), o rodapé é o mesmo de antes. `ENTRY_FIELDS` ganha `null_counts`: uma coluna de membro não pode ter esse nome. Com a opção, as colunas de dados do grupo passam a ser a união das chaves de `null_counts` dos membros mantidos, das colunas dos membros gravados na rodada e de `schema=`; as linhas mantidas são projetadas para esse conjunto (tipos do arquivo existente), de modo que a coluna que só um membro removido trazia (uma versão antiga que saiu do bruto) sai do arquivo sem reescrever nem decodificar os membros mantidos. Sem a opção, as colunas seguem as do arquivo existente.
- Origem completa no rodapé: `LakeWriter.origin_complete(raw, *, member=None, contract_version=None, converter_version=None, converter=None)` diz se um bruto que gera várias saídas (um Parquet por ano, por grupo, por membro de um ZIP) está no lake com **todas** elas. `origin_recorded` só prova que os Parquets que existem estão atuais; uma conversão interrompida no meio (kill, falta de memória ou de espaço, erro num ano) deixa parte das saídas e o pulo passava a ser permanente. O conversor declara, antes de gravar a primeira saída, a lista completa (`origin_outputs`, em `write_polars`, `write_duckdb`, `write_member` e `GroupMember.origin_outputs` de `write_group`), e ela vai no rodapé de cada Parquet: chave `quantilica.origin_outputs` (lista JSON ordenada) num arquivo por bruto, campo `outputs` da entrada do membro em `quantilica.members` num arquivo agrupado. Cada item é `"<partição hive>/<chave do arquivo>"`; `output_id(partitions, file_key_name)` monta o identificador com a mesma função que monta o caminho. `origin_complete` é verdadeiro quando os Parquets que citam o bruto, têm o `sha256` atual, passam nas regras de versão de `origin_recorded` e trazem declaração (os candidatos; os demais são sobras ignoradas) têm todos a mesma declaração e toda saída declarada existe entre eles. Lake gravado antes disso, sem nenhum candidato com declaração, dá falso (reabre o bruto). `converter=` compara a etiqueta gravada em `quantilica.converter`. `LakeWriter.origin_outputs(raw, *, member=None)` devolve a declaração vigente, para o conversor contar o que pulou. Sem `origin_outputs` nada muda na gravação nem na leitura dos rodapés; com ele, um arquivo já no lake sem a declaração (ou com outra) não é pulado, para que o próximo build a acrescente. `is_current`, `is_current_member`, `origin_matches` e `member_matches` aceitam `origin_outputs` com a mesma regra. A compactação por membros (`compact_members`) não carrega a declaração dos arquivos que junta. `expected=` (também em `origin_recorded`) é a lista de saídas que o conversor sabe, pelo caminho ou nome, que aquele bruto deve ter: `origin_complete` exige que todas estejam entre as declaradas e existam, e só considera os Parquets cuja declaração as inclui. Fecha o pulo falso de dois brutos com o mesmo nome **e os mesmos bytes** em pastas diferentes (`raw/2020/dados.csv`, `raw/2021/dados.csv`), que o rodapé só distingue pelo nome (`quantilica.origin_file` é `src.name`); a docstring deixa de dizer que isso nunca dá verdadeiro por engano, e `member=` não distingue as pastas. Documentado também: um ZIP com vários membros no mesmo dataset declara a **união** das saídas do ZIP em todas as gravações (`GroupMember.origin_outputs` inclusive), e um bruto que alimenta dois datasets precisa de `origin_complete` no writer de cada um.
- `digest: str | None = None` em `LakeWriter.origin_complete`, `origin_outputs` e `origin_recorded`: quando o chamador já calculou o `sha256` confiável do bruto (`sha256_file`), ele é usado no lugar de recalcular, o que evita reler o sidecar (ou o arquivo) a cada consulta numa montagem lenta.
- `LakeWriter.origin_recorded(raw, *, member=None, contract_version=None, converter_version=None)`: diz se o bruto já está no lake sem saber a partição, para conversores que só a descobrem depois de ler os dados (coluna `ano`, por exemplo) e por isso não podem chamar `is_current` antes. Só lê rodapés de Parquet (nunca colunas), indexados uma vez por instância do writer e refeitos depois que ela escreve. É verdadeiro quando todos os Parquets que citam o arquivo de origem (`quantilica.origin_file` ou `origin_file` de uma entrada de `quantilica.members`) registram o `sha256` do bruto (o do sidecar, quando confiável) e a versão de layout do writer, com as mesmas regras de `origin_matches` (partes completas, uma só execução, versão do contrato) e `member_matches` (versões do contrato e do conversor, quando informadas). Um bruto que gerou um Parquet por ano só conta como registrado se todos os anos estiverem com o mesmo `sha256`. Sempre falso com `force`.

### Alterado

- O índice de rodapés de `origin_recorded` deixa de ser válido só para a instância do writer que o montou: cada consulta lista os Parquets do dataset (nomes, tamanhos e horários, sem abrir rodapés) e relê só os que mudaram, de modo que gravações de outra instância ou de outro processo passam a ser vistas. A revalidação confere o horário de modificação dos **diretórios** (o do dataset e os de partição, aninhados inclusive) e lista de novo só os que mudaram; os arquivos de um diretório inalterado mantêm o carimbo, então uma consulta não custa um `stat` por Parquet (com 20 mil Parquets, de 55 ms para 0,1 ms), e um diretório recente demais (menos de 3 s) é listado de novo a cada consulta, por causa da resolução do relógio. O que o próprio writer publica sempre relista a pasta afetada. As leituras de rodapé já feitas sobrevivem às escritas da própria instância: o laço `if origin_complete: continue; escrever` sobre 300 brutos passa de 44.850 leituras de rodapé (quadrático) para 299. Em `quantilica.members`, entradas que não sejam objeto JSON são ignoradas (antes davam `AttributeError`). `ENTRY_FIELDS` ganha `outputs`: uma coluna de membro não pode ter esse nome.
- `origin_complete` e `origin_recorded` julgam a completude das partes pela **pasta**: depois que uma chave tem candidato, todo arquivo da pasta com o nome das saídas dela (`<chave>.parquet`, `<chave>-NNN.parquet`) precisa ser candidato do conjunto. Uma parte da mesma chave que não é (resto de uma divisão antiga que um `publish` interrompido não apagou, com sha antigo, outra etiqueta `converter=`, sem declaração, de outra execução ou com rodapé ilegível) duplicaria linhas na partição e agora dá falso, em vez de ser tratada como sobra ignorada, até uma nova gravação removê-la (a próxima gravação refaz, pois `is_current` também recusa a pasta). Só os nomes da listagem são usados, nenhum rodapé é aberto; sobras de outras chaves e de outras partições continuam ignoradas. Fecha também o caso do rodapé ilegível da última parte `-N` que fazia `-001..-(N-1)` parecerem completos.
- `LakeWriter.origin_outputs` aceita os mesmos filtros de `origin_complete` (`contract_version`, `converter_version`, `converter`, `expected`), para a contagem do que foi pulado usar os mesmos candidatos; só devolve a declaração quando as partes deles estão completas. Documentado: para um Parquet de arquivo único `converter_version` não é comparado (use `converter=` para separar revisões), e `digest=` precisa ser o `sha256_file` do próprio bruto.

- `origin_complete` ignora as sobras: só consideram-se os Parquets que citam o bruto (`member or raw.name`), têm o `sha256` atual, passam nos filtros de versão do contrato, versão do conversor, layout e `converter=` e trazem declaração. Antes, qualquer Parquet que citasse o bruto com sha antigo, outra versão ou etiqueta, ou sem declaração tornava a resposta falsa, de modo que restos de uma chave renomeada depois de uma revisão de layout, de um Parquet gravado antes de uma correção de colisão ou de um ano que saiu do bruto faziam o bruto ser reaberto a cada build para sempre. Exige-se pelo menos um candidato, todas as declarações dos candidatos iguais, partes completas e toda saída declarada existente entre eles. Continua falso: lake antigo sem nenhuma declaração, conversão nova interrompida (saída declarada faltando; o resto antigo não a substitui) e `sha256` mudado sem nada novo gravado. Com `expected=` a semântica não muda (só declarações que contêm o esperado). `origin_recorded` continua estrito (todos os Parquets que citam o bruto precisam estar atuais). `origin_outputs` passa a usar a mesma regra de candidato (sha atual e declaração presente), para contar o que foi pulado depois de um `origin_complete` verdadeiro mesmo com sobras sem declaração; antes devolvia `None` se algum Parquet de sha atual não tivesse declaração.
- Se um diretório existente do dataset não puder ser listado (`EIO`, `ENOTCONN` ou falta de permissão numa montagem), `origin_recorded`, `origin_complete` e `origin_outputs` respondem falso/`None` para qualquer bruto até que ele possa ser listado de novo, em vez de descartar os registros dele em silêncio e responder sobre um índice incompleto (o que poderia dar verdadeiro com as sobras escondidas, ou falso sem motivo). Nada é levantado, pois a consulta é um teste; um diretório que sumiu (`ENOENT`) continua só ausente.

## [0.14.0] - 2026-11-18

### Corrigido

- `list_source_parquets` levanta `LakePublishError` quando uma pasta da fonte (ou a raiz do lake) não pode ser listada (`EIO` ou `ENOTCONN` numa montagem de rede, falta de permissão). Antes o erro era ignorado e os Parquets da pasta sumiam do `_build.json`, o que levaria um publicador a apagá-los do destino. No `lake_build` a fonte passa a constar em `failed_sources` (`build manifest not written`), sem novo manifesto e com o marcador mantido.
- `convert_with_specs`: a exclusão das pastas dos outros datasets (quando o dataset não tem pasta própria e lê o que sobra do diretório de entrada) compara caminhos sem resolver links. Com a entrada sendo uma visão de links para uma montagem, `resolve()` saía da visão e arquivos de outro dataset eram convertidos também neste.

### Alterado

- O `LakeWriter` (`write_duckdb`, `write_polars`, `write_member`, `write_group`, `is_current`, `is_current_member`, `is_current_group`) deixa de ler o bruto inteiro para calcular o sha256: o `quantilica.analytics.lake.sha256_file` passou a ser um invólucro de `quantilica.core.manifests.trusted_sha256`, que usa o sha256 do sidecar `<arquivo>.manifest.json` quando ele é confiável (JSON válido, `size_bytes` igual ao tamanho atual e arquivo não mais novo que o sidecar) e só lê o arquivo quando não é. Com o bruto numa montagem de rede, isso evita baixar a fonte inteira a cada build. `QUANTILICA_LAKE_REHASH=1` força sempre a leitura. O nome `lake.sha256_file` continua sendo o que os pontos de escrita chamam, então quem o substitui (para contar ou guardar hashes) segue funcionando. `lake_audit` não muda: continua lendo os arquivos. **Requer `quantilica-core` com `trusted_sha256`** (o piso em `pyproject.toml` sobe no release).

## [0.13.0] - 2026-11-16

### Adicionado

- Marcadores de publicação para um lake numa pasta sincronizada por um cliente de nuvem, escrito por uma máquina e lido por outra, sem escrever nele (módulo novo `quantilica.analytics.lake_publish`). O cliente envia os arquivos em ordem qualquer, então quem lê precisa de um critério próprio de "publicado":
  - `lake_build` grava `<lake>/<fonte>/_em-atualizacao.json` (`build_id`, `host`, `iniciado_em`) antes de escrever qualquer coisa da fonte. Ao fim de um build em que todas as tarefas da fonte terminaram `ok`, grava, de forma atômica (temporário + `os.replace`), `<lake>/<fonte>/_build.json`: `build_id`, `concluido_em`, `versao_analytics` e o tamanho em bytes de TODOS os Parquets da fonte (inclusive os que o build não reescreveu, como num build de um dataset só). Build com tarefa falha, ou interrompido, não grava o manifesto e mantém o marcador; o manifesto de um build anterior fica como está. O `build_id` é o `run_id` da execução.
  - `lake_audit(..., read_only=True)`: a auditoria não escreve nada no lake. Fonte com marcador não é lida nem julgada (`em_atualizacao`, sem achados) e fonte sem `_build.json` é `incompleto`. O DuckDB do `check_dataset` passa a gastar o disco temporário em `QUANTILICA_LAKE_SCRATCH` ou no diretório temporário do sistema, e não em `.tmp` do diretório de trabalho (que podia ser o próprio lake).
  - Duas categorias de achado, sobre o manifesto de cada fonte: `manifesto_divergente` (arquivo listado e ausente, tamanho diferente, manifesto ilegível) e `parquet_fora_do_manifesto` (Parquet que o manifesto não lista).
  - `AuditReport.publicacao` (e `publicacao` no JSON): por fonte, `build_id`, `resultado` (`publicado` sem achados; `incompleto` só com achados do manifesto; `falhou` com outro achado; `em_atualizacao` com marcador, ou, fora do modo somente leitura, com marcador de um build que não bate com o `_build.json`) e `auditado_em`.
  - `lake_audit(..., state=ARQ)`: grava esses resultados num arquivo de estado fora do lake (mescla com o que já havia; um `state` dentro do lake é `ValueError`), lido pelos comandos de leitura do `quantilica-cli`.
  - `lake_audit(..., clear_marker=True)`: remove o marcador das fontes `publicado` (única escrita da auditoria no lake; `ValueError` com `read_only`).
  - `list_source_parquets(lake, fonte)`: os Parquets da fonte como a auditoria os vê, com o tamanho.
- Os arquivos `_em-atualizacao.json` e `_build.json` ficam na raiz da fonte e não viram dataset nem achado da auditoria.
- Detalhes dos marcadores de publicação:
  - Uma execução retomada publica toda fonte que marcou, inclusive a que já tinha terminado todas as tarefas antes (antes só as fontes com tarefa pendente recebiam o `_build.json`).
  - Fonte que o build não mudou (mesmos Parquets e tamanhos do `_build.json` atual) mantém esse manifesto, com o mesmo `build_id`, e perde o marcador desta execução: o estado de quem lê continua valendo e o armazenamento remoto não ganha versões à toa. Marcador deixado por uma execução anterior que falhou nunca é removido pelo build.
  - A auditoria lê o `_build.json` uma vez por fonte: o `build_id` gravado no estado é o que foi conferido.
  - A auditoria comum (sem `read_only` e sem `state`) não reprova por `manifesto_divergente` e `parquet_fora_do_manifesto`: viram avisos em `notes`, e o código de saída anterior fica. O resultado por fonte em `publicacao` continua levando essas divergências em conta. Com `read_only` ou `state` elas reprovam.
  - Com `read_only`, `tmp_sobrando` deixa a fonte `incompleto` (resto que ainda não foi apagado pela sincronização), não `falhou`.
  - `clear_marker`: a falha ao remover o marcador de uma fonte (`OSError`) vira aviso em `notes`; a auditoria segue e grava o estado e o relatório.
  - A escrita atômica e a remoção do marcador tentam de novo (5 vezes, de 0,2 s a 2 s) quando o Windows devolve `PermissionError` (arquivo em uso).
  - O disco temporário do DuckDB no `check_dataset` é uma pasta própria por chamada (`mkdtemp` em `QUANTILICA_LAKE_SCRATCH` ou no diretório temporário do sistema), removida no fim.
- Limitações dos marcadores de publicação: o manifesto compara só nomes e tamanhos (um arquivo reescrito com o mesmo tamanho passa); Parquets gravados fora do `lake build` (os `convert` dos fetchers) não geram manifesto, e uma auditoria `read_only` chama essa fonte de `incompleto`.

### Alterado

- `pyright` (modo `basic`, `include = ["src"]`) passa a fazer parte do grupo de dev e fica em 0 erros: `Field.dtype` aceita classe ou instância de dtype Polars, `to_parquet(compression=...)` é tipado com os codecs do Polars, e as demais correções são só de tipagem, sem mudar comportamento.

## [0.12.2] - 2026-11-16
### Corrigido

- `lake build`: a checagem de espaço em disco segue os links. A estimativa passa a ser feita por volume de destino real: a pasta de cada fonte no lake é resolvida (`realpath`, o que cobre link simbólico e junção do Windows) e as fontes são agrupadas pelo volume onde estão. Antes, tudo era comparado com o espaço livre do volume da raiz do lake, e uma fonte que mora noutro volume por um link fazia o build se recusar a começar embora o destino real tivesse espaço. O scratch continua à parte: no volume do `--scratch`, ou, sem ele, somado ao volume de cada fonte. O erro (`InsufficientDiskError`) diz qual volume não comporta a sua parte, quais fontes caem nele e quanto falta.
- `lake_audit`: pastas da raiz do lake que não são fonte são ignoradas, sem achado e sem contar em `datasets` ou `parquets`: as que começam com `.` ou `_`, e as que não têm `_dataset.json` nem Parquet em nenhum nível (por exemplo `ledger/`, com o retrato do ledger em `.jsonl.gz`). Uma pasta com Parquets e sem nenhum descritor continua sendo varrida (é uma fonte que perdeu os descritores). Quem nomeia a pasta em `sources` a varre de qualquer jeito.

## [0.12.1] - 2026-11-16

### Corrigido

- No Windows, a limpeza do diretório de trabalho conferia se um processo estava vivo com `os.kill(pid, 0)`, que lá envia Ctrl+C ao grupo de processos: o `lake build` se interrompia segundos depois de começar, assim que um segundo processo via a pasta `polars-<pid>` do primeiro. A conferência passa a usar a API do Windows, e uma pasta recente nem tem o pid consultado.
## [0.12.0] - 2026-11-15
### Adicionado

- `LakeWriter.write_group(group_key, members, ...)`: escreve todos os membros de um grupo (as partes de um mês, os membros de um ZIP, as séries de um ano) num único `<group_key>.parquet`, numa passada só. Pula o grupo inteiro quando nenhum membro mudou, reescreve uma vez quando algum mudou (`write_member` reescreve o grupo a cada membro) e copia do arquivo existente as linhas dos membros em dia: só o `data` dos membros alterados é avaliado (pode ser uma função, para não decodificar o que já está no lake). Nada é carregado na memória: `LazyFrame` vai por `sink_parquet`, `Path` de Parquet e `DuckSource` (um `SELECT` do DuckDB) passam pelo DuckDB, e o arquivo final sai de um `COPY` com spill em disco. A ordenação é opcional (`sort_by`, com custo de `ORDER BY` global); sem ela a escrita roda com `preserve_insertion_order` desligado e a ordem das linhas, e dos membros entre si, não é garantida. O grupo é sempre um arquivo só: `max_part_bytes` não se aplica a ele (aviso no log).
- `write_group`: um grupo tem um esquema só. Divergência de nome ou tipo de coluna entre os membros, ou com o arquivo existente, é `LakeError` (membro, coluna e os dois tipos), sem upcast silencioso. Duas divergências são resolvidas sem pedir: coluna toda nula (`NULL`) assume o tipo dos outros membros, e `TIMESTAMP_NS` com `TIMESTAMP` vira `TIMESTAMP`. O parâmetro `schema` (coluna para tipo DuckDB ou dtype do Polars; não pode nomear chave de partição, coluna de membro nem `_origem`) converte todos os membros e as linhas já gravadas, e preenche com nulos a coluna que falta. Todo cast é verificado pela ida e volta: se algum valor não nulo não sobrevive (`DOUBLE` arredondado para `BIGINT`, `'007'` virando `7`, `DECIMAL` com menos escala, `TIMESTAMP` cortado em `DATE`), `LakeError` com coluna, tipos e contagem; casts que alargam passam. Coluna de dados com o nome de uma coluna de membro (ou de `_origem`) é erro, e nome de coluna de membro igual a um campo da entrada do rodapé (`rows`, `origin_sha256`...) também.
- `write_group(prune=False)` aceita lista parcial: os membros do arquivo que não estão nela seguem intactos. Com o arquivo em estado inutilizável (outra versão de layout, outras colunas de membro, linhas que não somam, partes `-NNN`) recusa com `LakeError`; com `prune=True` reescreve e `removed` lista o que saiu.
- `write_group(replaces=[...])` e `replace_partition=True` indicam candidatos a apagar depois de publicar o grupo, sob o mesmo lock. Só é apagado o Parquet que não é agrupado (sem `quantilica.members`), tem `origin_sha256` igual ao de um membro do grupo e é do mesmo `source_id`/`dataset_id`; o que não passa fica no lugar, com aviso no log, em `GroupWriteResult.not_replaced` (outro grupo da mesma partição, arquivo escrito depois por outro caminho). `GroupWriteResult.replaced` lista o que saiu. Um grupo em dia aplica o mesmo teste.
- Chave de membro composta: `write_member`, `is_current_member` e `member_matches` aceitam a chave do membro (`member_key`), como `composite_file_key` de um membro de ZIP.
- Versões no skip: `write_group`, `write_member`, `is_current_member` e `member_matches` aceitam `contract_version` e `converter_version`, gravados em cada membro de `quantilica.members`. Quando o chamador passa uma versão, o membro só está em dia se a versão gravada for igual; um rodapé antigo, sem versão, é reconvertido. Sem versão no chamador, nada é comparado (os arquivos existentes seguem valendo).

### Alterado

- Com `QUANTILICA_LAKE_SCRATCH` definido (o `--scratch` do `lake build`), o Parquet temporário também é escrito lá, e não em `<dataset>/.tmp`, e o spill do DuckDB também vai para lá, e `configure_scratch()` (chamada uma vez por processo ao criar o primeiro `LakeWriter`) aponta `POLARS_TEMP_DIR` para `<scratch>/polars-<pid>` (removida ao sair), se a variável não estiver definida; o Polars lê a variável uma só vez por processo, então ela só vale se ainda não houve spill; só o arquivo pronto vai para o destino. A publicação decide pelo dispositivo (`st_dev`) antes de tentar o rename e, se ele falhar com `EXDEV`, `EINVAL`, `ENOTSUP` ou `EPERM`, copia o arquivo para `<dataset>/.tmp` e renomeia ali, de modo que o leitor nunca vê arquivo pela metade; o `.tmp` que fica vazio é removido. Um arquivo dividido em partes (`max_part_bytes`, caminhos não agrupados) tem todas as partes copiadas para o destino antes dos renames em sequência. Se a cópia de uma parte falhar, as cópias já feitas são apagadas. Cada diretório de trabalho no scratch (`lake-stage-*`, `lake-work-*`) leva um `owner.json` com pid e host; no primeiro `LakeWriter` do processo são removidos os que têm mais de 24 h e cujo pid não existe mais neste host (sem `owner.json`, 7 dias). Sem a variável, nada muda.

### Corrigido
- CI: o `uv sync` do workflow de testes deixa de passar `--index` e `--index-strategy` do índice Quantilica. O pacote não depende de nada que só exista no índice, e o GitHub Pages responde com 503 intermitente quando o caminho não existe, o que derrubava o job.

## [0.11.2] - 2026-11-10

### Corrigido

- `lake`: a conversão de um pacote ZIP/7z deixa de recusar (`contains no data files (.csv/.txt)`) quando o membro de dados não termina em `.csv`/`.txt`, como nos arquivos da Receita Federal (CNPJ: `*.EMPRECSV`, `*.ESTABELE`, `F.K03200$W.SIMPLES.CSV.D60711`) e da RAIS (`*.COMT`). Quando há membros `.csv`/`.txt`, só eles são lidos, como antes. Quando não há, são lidos os demais membros (com aviso no log se forem vários), exceto arquivos ocultos, entradas `__MACOSX`, nomes de documentação (`LEIA-ME`, `README`, `LICENCA`, `layout...`, `Dicionario...`, com ou sem sufixo) e sufixos que não são dado (`.pdf`, `.doc(x)`, `.xls(x)`, `.htm(l)`, imagens, `.json`, `.dbf`, `.parquet`, `.sql`, scripts, somas de verificação e similares); um pacote só com esses continua dando erro. Com `members` informado, o padrão vale para todos os arquivos extraídos, sem filtro de sufixo. A detecção de codificação, a busca de `skip_until` e a detecção de separador do conversor por especificação leem do ZIP o mesmo membro que a conversão lerá (respeitando `members`).

## [0.11.1] - 2026-11-06

### Corrigido

- `lake_audit`: `versao_duplicada` não acusa mais um arquivo bruto dividido entre partições `ano=` pelo ano das linhas (um CSV que gera um Parquet por ano, todos com o mesmo nome e a mesma origem). Origem e membro iguais em partições que diferem só no `ano=` contam como um lugar só; dois Parquets da mesma origem na mesma partição, a mesma origem em partições que diferem em outra chave (`mes=`), em datasets distintos ou em duas versões `@AAAAMMDD` continuam sendo duplicata. Limite: o rodapé não diz quais anos o Parquet contém, então uma cópia manual para outra partição `ano=` não é detectada.

## [0.11.0] - 2026-11-06

### Alterado

- `lake_build`: os perfis de recursos passam a se chamar `batch` (6 processos, 14GB cada) e `monolithic` (1 processo, 64GB). Os nomes `96gb-batch` e `96gb-monolithic` continuam aceitos, mas emitem `DeprecationWarning`.

### Corrigido

- `lake_audit`: `versao_duplicada` não acusa mais um arquivo bruto multimembro (por exemplo um ZIP que gera um Parquet por mês) como "o mesmo arquivo em N lugares". A identidade da cópia passa a ser `(nome da origem, sha256, membro)`, com o membro lido da chave de arquivo composta do rodapé. A duplicação real (o mesmo membro convertido duas vezes, ou duas versões `@AAAAMMDD` da mesma chave) continua sendo detectada.

## [0.10.0] - 2026-11-04

### Adicionado

- `lake.convert_with_specs()` lê `.gz` (descomprimido), `.dbf` e `.dbc`. O DBF é lido por um leitor próprio (`dbf.read_dbf()`); o DBC precisa de `datasus-dbc` ou `pyreaddbc` e, sem eles, o erro diz o que instalar. O leitor `"dbf"` entra em `DatasetSpec.reader`.
- `DatasetSpec.members` passa a valer: glob (sem diferenciar maiúsculas) que escolhe quais arquivos de texto de um ZIP/7z são lidos; sem correspondência é erro. `LakeWriter.write_duckdb()` aceita `members`.
- `DatasetSpec.fallback` (padrão `True`): se o cabeçalho não contém o separador declarado mas contém outro entre `; , tab |`, usa esse; se o palpite UTF-8 do `encoding="detect"` falha, tenta de novo como Latin-1. Os dois avisam no log; com `False` a especificação vale exatamente como escrita.
- `reader.read_csv_resilient()`: `lazy=True` devolve um `LazyFrame` sem carregar o arquivo (outros encodings e bytes nulos passam por uma cópia temporária em UTF-8 gerada em blocos), `max_bytes` recusa a leitura em memória de arquivo maior que o limite, `br_nulls=True` aplica os marcadores brasileiros de nulo e `fallback_encodings` lista encodings a tentar depois do explícito.
- `geo.extract_wkb_and_bbox()` aceita `source_epsg` e lê shapefile, GeoPackage, FlatGeobuf, KML e GML quando o extra `quantilica-analytics[geo]` (geopandas, pyogrio, pyproj) está instalado; sem ele, o `ImportError` explica como instalar.
- `schema.EraSchemaResolver.resolve()` aceita `strict_cast` e expõe `cast_failures` (valores que viraram nulo no cast, por coluna).

### Corrigido

- `DatasetSpec.partition_types` seguia uma regra própria (`mes` e `trimestre` como inteiros) e passa a usar `partition_types_for()` do `quantilica-core`: só `ano` é inteiro, `mes`, `trimestre` e as demais chaves são `varchar`, como no layout `mes=01`.
- `convert_with_specs()`: o latin-1 deixa de ser lido como cp1252 (no leitor Polars e em `find_skip_until()`); o arquivo de layout de largura fixa é achado pela chave do arquivo (`file_key`), também com extensões empilhadas como `.txt.gz`, e o próprio arquivo de layout deixa de ser tratado como dado; a leitura de largura fixa deixa de falhar com o DuckDB 2.0; `detect_encoding()` e `find_skip_until()` olham dentro de `.gz` e `.zip`, e um caractere multibyte cortado no limite de 64 KB não conta mais como UTF-8 inválido.
- `read_csv_resilient()` não impõe mais `DEFAULT_BR_NA` como valores nulos por padrão (passe `br_nulls=True` ou `null_values=`) e não recua mais em silêncio de um `encoding` explícito para cp1252/latin-1; o recuo sem `encoding` continua, agora com aviso.
- `EraSchemaResolver.resolve()` não zera mais valores em silêncio ao converter para o tipo canônico: o valor que não converte continua virando nulo (padrão `strict_cast=False`), mas com aviso no log e contagem em `cast_failures`.
- `geo.extract_wkb_and_bbox()` ignorava `target_epsg`: agora reprojeta com pyproj quando o CRS de origem difere do alvo (4326 e 4674 contam como o mesmo CRS) e levanta `ImportError` claro se o pyproj faltar.

## [0.9.0] - 2026-11-03

### Adicionado

- `lake.DatasetSpec`, `lake.SpecLakeConverter`, `lake.convert_with_specs()` e `lake.ConvertResult`: conversor do lake dirigido por especificação. Cada `DatasetSpec` declara dataset, chaves de partição, como extraí-las do caminho e como ler o arquivo (DuckDB, Polars, largura fixa ou Parquet, com encoding, separador, preâmbulo e renomeação de colunas), e o `SpecLakeConverter` implementa o contrato `quantilica.lake` do `quantilica-core` a partir de uma lista delas, em vez de cada coletor reescrever o laço de conversão. `ConvertResult` reúne arquivos convertidos, pulados e erros.
- `fixed_width`: leitura de arquivos de largura fixa pelo DuckDB. `FixedField`, `layout_from_datasus()` (tabela de layout do DATASUS, como a da tabela de procedimentos do SUS), `layout_from_sas_input()` (instrução `INPUT` do SAS, como a do IBGE) e `fixed_width_sql()`.
- `reader.read_csv_resilient()`, `lake.detect_encoding()` e `lake.find_skip_until()`: leitura de CSV que detecta o encoding (UTF-8 com recuo para cp1252/latin-1), mantém como texto as colunas de código (preserva zeros à esquerda), remove bytes nulos e tolera linhas irregulares; `find_skip_until()` acha o fim do preâmbulo pelo prefixo da linha de cabeçalho.
- `geo.geometry_to_wkb()` e `geo.extract_wkb_and_bbox()`: convertem geometrias GeoJSON em WKB e extraem as colunas escalares de caixa delimitadora (`geom_wkb`, `bbox_*`) para o lake. Constantes `GEOMETRY_WKB_COLUMN` e `BBOX_COLUMNS`.
- `schema.EraSchemaResolver`: mapeia os esquemas de várias eras de uma série histórica para um contrato canônico.
- `lake_build` ganha `profile` (`96gb-batch` e `96gb-monolithic`, que fixam número de processos e memória) e `datasets` (converte só os datasets pedidos); os dois chegam ao `quantilica lake build` como `--profile` e `--dataset`.
- `LakeWriter.write_duckdb()` e `LakeWriter.is_current()` aceitam `file_key_name` e `src_origin` (chave e origem do arquivo quando a leitura vem de um arquivo extraído), e `write_duckdb()` aceita `skip` (linhas de preâmbulo) e `decimal_comma`.
- O lake usa `partition_types_for()` e `composite_file_key()` do `quantilica-core` para tipar as partições e compor a chave de arquivo.

### Alterado

- Exige `quantilica-core>=0.16.0`.
- `lake_build` passa a distinguir execuções. Ao terminar sem interrupção (com ou sem
  tarefas com erro), cada execução grava no fim do seu `.jsonl` uma linha de fechamento
  `{"run_id", "event": "run_complete", "finished_at", "tasks", "failed"}`; as linhas de
  tarefa não mudam. Ao iniciar: se a execução mais recente não tem o fechamento (foi
  interrompida), ela é retomada (mesmo `run_id` e arquivo, pulando as tarefas `ok`); se
  terminou, começa uma execução nova que roda todas as tarefas, e os conversores só
  reconvertem o que mudou no bruto (arquivos já no lake com o mesmo `sha256` são pulados).
  Antes, qualquer tarefa concluída em qualquer execução anterior era pulada para sempre,
  e chegar uma versão nova do bruto não gerava reconversão.
- `retry_errors=True` refaz só as tarefas com erro da execução mais recente (terminada ou
  não), mais as ainda não registradas dela se foi interrompida; numa execução terminada,
  abre uma execução nova só com essas tarefas. `force=True` abre sempre uma execução nova
  com tudo forçado. Um `run_id` explícito de execução já terminada levanta `LakeBuildError`;
  o de uma interrompida a retoma.
- `BuildSummary.resumed_run` informa se a execução retomou uma interrompida, e
  `BuildSummary.format()` passa a avisar. Arquivos `.jsonl` de versões anteriores, sem
  linha de fechamento, são tratados como execução interrompida (o mais recente é retomado).

## [0.8.0] - 2026-10-30

### Adicionado
- `lake_audit(lake_dir, input_dir=..., ledger=..., ...)` audita um lake e devolve um
  `AuditReport` (`ok`, `to_dict()`, `to_json()`, `to_text()`). Confere, sem ler os
  arquivos inteiros: os rodapés de todos os Parquets (incluindo os membros dos arquivos
  agrupados) e a integridade do último row group (lê só a coluna mais barata dele); o
  `sha256` de cada origem contra o bruto (manifesto ao lado do arquivo, ou o hash dele) e/ou
  contra um export do ledger em JSONL ou CSV (`caminho`, `sha256`); a cobertura; versões
  duplicadas; profundidade de partição uniforme por dataset; restos de escrita (`.tmp`); e o
  `check_dataset` de cada dataset. Junções e links de diretório não são contados duas
  vezes. Os rodapés são lidos em threads, o hash dos brutos sem manifesto também, e os
  brutos com manifesto nunca são relidos (`rehash=True` força). `report.timings` traz os
  segundos de cada etapa.
- A origem de um Parquet é casada por nome **e** `sha256`, não só pelo nome: o rodapé guarda
  o nome do arquivo sem a pasta, e uma fonte pode repetir o mesmo nome em várias pastas com
  conteúdos diferentes (`rfb-cnpj`). A proveniência está correta se algum arquivo bruto com
  aquele nome tiver o `sha256`; `sha256_divergente` só quando nenhum tiver, e o achado traz
  os `sha256` completos dos dois lados em `details` (no JSON). Origem com o `sha256` da
  versão vigente do mesmo arquivo, só com outro carimbo de data no nome, não é
  `origem_superada` e o arquivo vigente conta como coberto. `versao_duplicada` é o mesmo
  (nome, `sha256`) em mais de um Parquet ou membro, ou duas versões do mesmo arquivo
  (pasta, chave) no lake; nunca o mesmo nome em pastas diferentes, nem o mesmo arquivo que a
  fonte publicou em duas pastas.
- Com `input_dir` e `ledger` juntos, o ledger é a referência: uma origem que bate com o
  ledger, mas não com o arquivo do bruto local, não reprova; vira aviso de bruto local
  desatualizado (`counts["stale_raw_files"]`).
- Cobertura só nas fontes com conversor (`converters`, ou os entry points `quantilica.lake`
  quando `None`) ou com diretório no lake. Os arquivos das outras fontes só são contados
  (`counts["files_without_converter"]` e um aviso) e não reprovam. Arquivos sob pastas cujo
  nome começa com `_` (`_documentacao`, `_auxiliar`) contam como ignorados (`auxiliar`)
  quando o conversor não tem `inventory()` que os cubra; o `inventory()` prevalece.
  Arquivos vigentes sem Parquet, não ignorados, continuam sendo `sem_parquet`; os gêmeos de
  formato, os não tabulares, as exceções conhecidas e o que o `inventory()` declarar
  ignorado não reprovam.
- `footer_from_metadata` em `quantilica.analytics.lake`: o mesmo dicionário de `_footer`,
  a partir de um rodapé já aberto.
- `quantilica.analytics.lake_build.lake_build(input_dir, lake_dir, ...)`: constrói o lake
  a partir de uma árvore de brutos, com uma tarefa por `(fonte, dataset)`. Os datasets de
  cada fonte vêm de `converter.datasets()` (nunca do nome da pasta, que nem sempre é o id)
  e cada tarefa roda num processo próprio: `MemoryError`, queda do processo ou exceção de
  uma tarefa não derrubam as outras. Ao interromper (Ctrl+C, SIGTERM, SIGHUP, Ctrl+Break),
  todos os processos filhos e seus descendentes são encerrados.
- O andamento fica em `<lake>/.build/<run-id>.jsonl`, uma linha por tarefa concluída
  (fonte, dataset, início, fim, status `ok`/`erro`, contagens e mensagem). Uma nova
  execução pula o que já terminou sem erro; `retry_errors=True` refaz só as que falharam e
  `force=True` refaz tudo.
- Memória, threads e diretório temporário do DuckDB viram parâmetros (`memory`, `threads`,
  `scratch`); antes de converter, `lake_build` compara o espaço livre dos volumes com uma
  estimativa a partir do bruto pendente (`InsufficientDiskError`; `check_disk=False` ignora).
- `keep_awake()`: context manager que impede a suspensão do sistema (Windows, macOS e
  Linux, quando o sistema oferece o bloqueio); `lake_build` o usa por padrão.
- `BuildSummary` com o resumo por fonte (convertidos, pulados, erros, tarefas com erro) e
  `has_errors` para decidir o código de saída.

## [0.7.1] - 2026-10-30

### Corrigido
- `scan_dataset` (e o leitor Polars de `check_dataset`) lê datasets cujo esquema muda
  entre arquivos, como uma coluna que a fonte passou a publicar em anos posteriores.
  Antes, o Polars tomava o esquema do primeiro arquivo e recusava os demais ("extra
  column in file outside of expected schema"). Os arquivos passam a ser combinados pelo
  nome da coluna, com supertipos e nulos nas colunas ausentes, como o `union_by_name` do
  DuckDB; quando todos têm o mesmo esquema, a leitura continua num `scan_parquet` só.
- `check_dataset` conta as linhas no Polars por partição: num dataset com mais de 4,29
  bilhões de linhas, a contagem única estourava o inteiro de 32 bits do Polars.

## [0.7.0] - 2026-10-30

### Adicionado
- Arquivos agrupados no lake: `LakeWriter.write_member` grava um arquivo bruto no Parquet
  da partição (`<grupo>.parquet`), que reúne as linhas de vários brutos. Cada linha leva o
  `file_key` do bruto em `_origem`, as colunas de membro (como `uf`) entram como colunas
  literais, as linhas são ordenadas por elas e o rodapé guarda a proveniência de cada
  membro em `quantilica.members`. Regravar um membro troca só as suas linhas.
  `LakeWriter.is_current_member` pula o bruto que já está no grupo com o mesmo `sha256`.
- `compact_members(dataset_dir, member_keys)` converte um dataset particionado por essas
  chaves (por exemplo `uf=`) em arquivos agrupados, a partir dos Parquets existentes e
  sem reconverter os brutos. Quando há mais de uma versão do mesmo bruto, fica a mais
  nova. `workers` grava vários grupos ao mesmo tempo.

### Corrigido
- O `LakeWriter` grava o Parquet em disco (`fsync`) antes de publicá-lo por rename. Sem
  isso, uma queda de energia logo depois podia deixar o arquivo publicado truncado.

### Alterado
- Exige `quantilica-core>=0.14.1`, cujo `file_key` tira a data dos DBCs: `compact_members`
  depende disso para manter só a versão mais nova de cada bruto.

## [0.6.0] - 2026-10-29

### Adicionado
- `LakeWriter.write_duckdb` aceita `quote` e `escape` para fixar o dialeto do CSV.
  Sem eles (padrão), o DuckDB segue detectando o dialeto sozinho.
- `LakeWriter.is_current(src, partitions=...)` informa se o arquivo já está no lake com o
  mesmo `sha256`, para o conversor pular uma leitura cara antes de fazê-la.
- Variável `QUANTILICA_LAKE_SCRATCH`: quando definida, a extração de ZIP/7z e o
  temporário do DuckDB vão para esse diretório em vez do staging do dataset; o Parquet
  continua sendo montado ao lado do dataset e publicado por renomeação.
- `LakeWriter.write_duckdb` aceita `parallel=False` para ler com uma só thread, exigido
  pelo DuckDB quando há campos entre aspas com quebra de linha.

### Corrigido
- `write_duckdb` converte para UTF-8, antes da leitura, a entrada Latin-1 que contém
  bytes entre 0x80 e 0x9F. O decodificador `latin-1` do DuckDB rejeita esses bytes
  ("File is not latin-1 encoded"), embora sejam válidos em Latin-1.

## [0.5.0] - 2026-10-27

### Adicionado

- `lake`: novo módulo `quantilica.analytics.lake` para gravar e ler o lake Parquet particionado no estilo Hive (`<fonte>/<dataset>/<chave>=<valor>/<file_key>[-NNN].parquet`, com `_dataset.json`). Depende do módulo `quantilica.core.lake` (pin `quantilica-core>=0.13.0`).
  - `LakeWriter.write_duckdb()`: converte CSV/TXT, ZIP e 7z em streaming com DuckDB (qualquer encoding, com ou sem cabeçalho, `rename`). `required` recusa páginas de erro HTML salvas como CSV antes de gravar qualquer coisa. Colunas tipadas por um `DataContract` passam por `TRY_CAST`, e as falhas viram nulo contado em `quantilica.cast_nulls`.
  - `LakeWriter.write_polars()`: grava `DataFrame` ou `LazyFrame` (`sink_parquet` em streaming quando o plano permite) com as mesmas garantias.
  - Ambos gravam de forma atômica (`.tmp` + `os.replace`), seguram o lock do dataset, apagam partes `-NNN` órfãs de uma divisão anterior do mesmo `file_key`, recusam sobrescrever o arquivo de outro `file_key` e atualizam o `_dataset.json`. `max_part_bytes` divide a saída em partes.
  - Staging seguro de arquivos multi-partes: partes em `.tmp/` usam extensão `.parquet.tmp` durante a geração para isolar leituras concorrentes com globs `**/*.parquet` de capturarem arquivos intermediários.
  - Resolução ancorada de nomes de partes: chaves terminadas em hífen e números (ex.: `caged-001.csv`) são preservadas integralmente sem colisão na detecção de partes `-NNN`.
  - Remoção preventiva de colunas de partição: colunas coincidentes com as chaves de partição Hive são omitidas do payload físico do Parquet, prevenindo duplicação em disco.
  - Metadados `quantilica.*` no rodapé do Parquet: `origin_sha256`, `lake.layout_version`, `source_id`, `dataset_id`, `file_key`, `origin_file`, `converted_at`, `converter`, `contract.id`/`contract.version` e os campos do manifesto da origem.
  - Idempotência: o arquivo é pulado (`status="skipped"`) quando `origin_sha256`, a versão do layout e a versão do contrato batem com o Parquet existente; `force=True` reconverte.
  - `check_dataset()`: devolve a lista de desvios do contrato (descritor, diretórios `k=v`, nomes `<file_key>[-NNN].parquet`, metadados obrigatórios) e confere que DuckDB, Polars e PyArrow leem o mesmo número de linhas e os mesmos tipos de partição.
  - `scan_dataset()` (`LazyFrame` do Polars) e `duckdb_view_sql()` (`CREATE VIEW` com `hive_partitioning` e `hive_types`) leem o dataset com as colunas de partição nos tipos declarados no descritor, sem depender de inferência (`mes=09` continua `"09"`).

### Alterado

- `pyproject.toml`: `duckdb>=1.2.0` entra nas dependências.

## [0.4.0] - 2026-10-18

### Adicionado

- `writer`: `to_parquet()` aceita o parâmetro `source_path` para ler automaticamente o sidecar `<source_path>.manifest.json` via `read_manifest_sidecar` (`quantilica-core>=0.12.0`) quando `manifest` não for fornecido explicitamente.

### Alterado

- `pyproject.toml`: licença migrada para expressão SPDX PEP 639 (`license = "MIT"` + `license-files = ["LICENSE"]`), `hatchling>=1.27` e piso `quantilica-core>=0.12.0`.

## [0.3.0] - 2026-10-02
### Adicionado
- `normalize_brazilian_numbers()`: renormaliza colunas numéricas formatadas
  no padrão brasileiro (`1.234,56`) para `Float64` com cast seguro
  (`strict=False`), preservando colunas já numéricas e sentinelas (`-9999`,
  `N/D`, `NA`, `n.a.`, `n.d.`, `-`, `não disp`, `""`), além de sinal contábil
  entre parênteses/trailing (`(1.234,56)`, `1.234,56-`).
- `DEFAULT_NULL_SENTINELS`: constante canônica de sentinelas de null
  centralizada em `schema`, cruzando as listas de `reader` e `writer`.
- `read_brazilian_csv()` agora tenta UTF-8 primeiro e, em caso de erro de
  decodificação, faz fallback automático para Latin-1, com rewind do source
  consumível entre tentativas.
- `to_parquet()` com escrita atômica (arquivo temporário
  `<target>.tmp.parquet` no mesmo diretório seguido de `os.replace`) e
  persistência dos metadados `quantilica.*` derivados do manifest:
  sidecar JSON atômico em `<target>.manifest.json` + injeção no header
  Parquet.
### Alterado
- `DEFAULT_BR_NA` passa a ser alias de retrocompatibilidade de
  `DEFAULT_NULL_SENTINELS`, que agora também trata `n.a.`, `n.d.`, `-`,
  `não disp` e `""` como null por padrão.
- O grupo dev passa a instalar `pandas>=2.0`, exercitando o caminho
  `engine="pandas"` no suite de testes.

## [0.2.1] - 2026-08-31
### Corrigido
- Quitação de dívida de lint (E501/docstrings longas) herdada dos sweeps de
  documentação de 2026-08-14; nenhum comportamento alterado.

## [0.2.0] - 2026-06-04

Primeira entrada em formato Keep a Changelog; documenta o estado do pacote nesta
versão. Mudanças anteriores estão registradas no histórico de commits.

### Adicionado

- `quantilica.analytics.reader`: leitura multi-formato (CSV, JSON, Excel, DBF)
  integrada ao `LocalStorage` e aos manifestos do `quantilica-core`, com detecção
  automática de encoding e delimitadores.
- `quantilica.analytics.schema`: `DataContract` para validação preventiva de
  layout (colunas, tipos e campos obrigatórios).
- `quantilica.analytics.writer`: conversão para Parquet (`to_parquet()`) com
  compressão `zstd`, particionamento e metadados de proveniência (SHA-256) no
  header do arquivo.
