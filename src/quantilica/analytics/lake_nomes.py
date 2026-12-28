"""Nomes de colunas do lake: normalização, glossário conformado e verificação.

Este módulo não lê dados e não depende do motor (``lake.py``): só de texto. Serve
a três usos:

* **Normalizar** um cabeçalho cru para o padrão do lake, ``snake_case`` ASCII
  (:func:`normalizar_nome`, :func:`normalizar_nomes_unicos`). Para nomes que não
  começam por dígito e cabem em 63 caracteres, dá o mesmo resultado que o
  normalizador interno do motor (``lake._normalize_name``/``_unique_names``).
* **Casar** o nome que a fonte traz com o nome do contrato, sem diferenciar
  caixa, acento, espaço nem pontuação (:func:`chave_de_casamento`), e **sugerir**
  o nome conformado do :data:`GLOSSARIO` para um cabeçalho da fonte
  (:func:`sugerir_nome_glossario`).
* **Verificar** se um nome já conforma (:func:`verificar_nome`) e qual tipo o
  glossário espera dele (:func:`tipo_esperado_pelo_glossario`,
  :func:`tipos_logicos_esperados`); é o que a auditoria do lake
  (``lake_audit``, categorias ``nome_coluna`` e ``tipo_proibido``) usa.

Padrão dos nomes
----------------
``^[a-z][a-z0-9_]*$``, no máximo 63 caracteres, em português, descritivos.
Prefixos semânticos: ``data_*`` (data), ``data_hora_*`` (instante), ``valor_*``,
``quantidade_*``, ``percentual_*``, ``codigo_*``, ``nome_*``, ``descricao_*``,
``sigla_*``; flag booleana como predicado (``ativo``, ``possui_x``). Nomes
reservados do motor: ``_origem``, ``geom_wkb`` (e ``geom_status``,
``geom_wkb_original``) e ``bbox_minx/miny/maxx/maxy``.

O glossário traz o nome conformado de conceitos que atravessam fontes (``ano``,
``sigla_uf``, ``codigo_municipio_ibge``, ``cnpj``...), com o tipo esperado e os
nomes que as fontes usam hoje para o mesmo conceito. Um sinônimo pode servir a
mais de um conceito (``municipio`` é ora o nome, ora o código): nesse caso
:func:`sugerir_nome_glossario` devolve todos os candidatos, e a escolha é do
contrato do dataset.
"""

from __future__ import annotations

import re
import unicodedata
from dataclasses import dataclass, field

MAX_NOME = 63
"""Tamanho máximo de um nome de coluna (limite do identificador do PostgreSQL)."""

PADRAO_NOME = re.compile(r"^[a-z][a-z0-9_]*$")
"""Padrão que todo nome de coluna do lake deve cumprir (além de ``MAX_NOME``)."""

PREFIXO_DE_DIGITO = "col_"
"""Prefixo do nome que começaria por dígito (``2020`` -> ``col_2020``)."""

NOME_VAZIO = "col"
"""Nome de um cabeçalho que não deixa nenhum caractere alfanumérico."""

# Uma truncagem que cairia no meio de uma palavra recua até o ``_`` anterior, desde
# que sobrem ao menos tantos caracteres; senão corta seco em MAX_NOME.
_MIN_APOS_RECUO = 16

RESERVADOS: dict[str, str] = {
    "_origem": "string",
    "geom_wkb": "binary",
    "geom_status": "string",
    "geom_wkb_original": "binary",
    "bbox_minx": "float64",
    "bbox_miny": "float64",
    "bbox_maxx": "float64",
    "bbox_maxy": "float64",
}
"""Nomes reservados do motor e o tipo lógico de cada um."""

# Prefixos crípticos do estilo das bases públicas (DATASUS, INEP...): o nome
# conformado os escreve por extenso.
PREFIXOS_CRIPTICOS: dict[str, str] = {
    "co_": "codigo_",
    "cd_": "codigo_",
    "nu_": "numero_/quantidade_",
    "nr_": "numero_",
    "tp_": "tipo_",
    "sg_": "sigla_",
    "no_": "nome_",
    "nm_": "nome_",
    "ds_": "descricao_",
    "vl_": "valor_",
    "dt_": "data_",
    "qt_": "quantidade_",
}


def _ascii(texto: str) -> str:
    return unicodedata.normalize("NFKD", texto).encode("ascii", "ignore").decode()


# --- normalização ---------------------------------------------------------------------


def _truncar(nome: str, limite: int = MAX_NOME) -> str:
    """Corta ``nome`` em ``limite`` caracteres, de preferência entre palavras."""
    if len(nome) <= limite:
        return nome
    corte = nome[:limite]
    if nome[limite] != "_":  # o corte cairia no meio de uma palavra
        recuo = corte.rfind("_")
        if recuo >= _MIN_APOS_RECUO:
            corte = corte[:recuo]
    return corte.rstrip("_")


def normalizar_nome(texto: str) -> str:
    """Nome de coluna conformado a partir de um cabeçalho cru.

    NFKD para ASCII, minúsculas, qualquer sequência fora de ``[0-9a-z]`` vira um
    ``_``, sem ``_`` nas pontas (``"Município (UF)"`` -> ``municipio_uf``). Nome
    vazio vira ``col``; nome que começa por dígito ganha o prefixo ``col_``; nome
    com mais de 63 caracteres é truncado entre palavras (no último ``_`` que deixe
    ao menos 16 caracteres) ou, sem fronteira, em 63.

    ``%``, ``$``, ``°``, ``º`` e ``ª`` são escritos (``pct``, ``cifrao``, ``o``,
    ``o``, ``a``) antes da limpeza: ``"Taxa (%)"`` dá ``taxa_pct``, e a chave de
    casamento do nome proposto bate com a do cabeçalho original. É a única
    divergência deliberada do motor legado.

    Para um cabeçalho sem esses sinais, que não começa por dígito e cabe em 63
    caracteres, o resultado é o de ``quantilica.analytics.lake._normalize_name``
    (o motor sem contrato não muda).

    Normalizar não é conformar ao glossário: ``"UF"`` dá ``uf``, e o nome do
    glossário (``sigla_uf``) vem de :func:`sugerir_nome_glossario` e do contrato.
    """
    texto = re.sub(r"[^0-9a-zA-Z]+", "_", _ascii(_trocar_simbolos(texto)))
    texto = texto.strip("_").lower()
    if not texto:
        return NOME_VAZIO
    if texto[0].isdigit():
        texto = PREFIXO_DE_DIGITO + texto
    return _truncar(texto)


def normalizar_nomes_unicos(nomes: list[str]) -> list[str]:
    """Normaliza uma lista de cabeçalhos e desambigua os repetidos (``_2``, ``_3``...).

    Cada nome sai distinto dos demais e com no máximo 63 caracteres: o sufixo
    entra dentro do limite (a base é encurtada se preciso), e um sufixo que
    colidiria com outro nome da lista passa para o número seguinte. Para listas
    sem colisão dessa espécie o resultado é o de ``lake._unique_names``.
    """
    usados: set[str] = set()
    contador: dict[str, int] = {}
    saida = []
    for bruto in nomes:
        base = normalizar_nome(bruto)
        candidato = base
        if base in usados:
            n = max(contador.get(base, 1), 1)
            while True:
                n += 1
                sufixo = f"_{n}"
                candidato = _truncar(base, MAX_NOME - len(sufixo)) + sufixo
                if candidato not in usados:
                    break
            contador[base] = n
        usados.add(candidato)
        saida.append(candidato)
    return saida


# Sinais que mudam o sentido de um cabeçalho e por isso não são descartados:
# ``Valor (%)`` é outra coluna que ``Valor``. ``$`` é ``cifrao`` (e não ``s``) para
# que ``R$`` e ``RS`` não colidam.
_SIMBOLOS = {"%": "pct", "$": "cifrao", "°": "o", "º": "o", "ª": "a"}


def _trocar_simbolos(texto: str) -> str:
    for sinal, palavra in _SIMBOLOS.items():
        texto = texto.replace(sinal, palavra)
    return texto


def chave_de_casamento(texto: str) -> str:
    """Chave para casar o nome da fonte com o do contrato (sem caixa, acento, sinal).

    ``"Código do Município"``, ``"CODIGO_DO_MUNICIPIO"`` e ``"codigoDoMunicipio"``
    dão a mesma chave (``codigodomunicipio``). Só sobram letras ASCII e dígitos;
    ``""`` quando não sobra nada. Os sinais ``%``, ``$``, ``°``, ``º`` e ``ª``
    viram ``pct``, ``s``, ``o``, ``o`` e ``a`` antes da limpeza: ``Valor (%)``
    (``valorpct``) não casa com ``Valor``. É a chave que
    :func:`quantilica.analytics.schema.fold_name` usa.
    """
    return re.sub(r"[^0-9a-z]+", "", _ascii(_trocar_simbolos(texto)).lower())


# --- glossário ------------------------------------------------------------------------


@dataclass(frozen=True)
class EspecGlossario:
    """Especificação de um nome conformado do glossário.

    ``tipo`` é o tipo lógico do contrato (``string``, ``int32``, ``date``,
    ``float64``, ``decimal``); ``tipos_aceitos`` lista os que a auditoria aceita
    (por padrão só ``tipo``; ``valor`` aceita ``decimal`` e ``float64``).
    ``comprimento`` é o tamanho fixo do texto, quando há. ``sinonimos`` são nomes
    que as fontes usam para o mesmo conceito, como aparecem na fonte.
    ``proposto`` marca um nome ainda não fixado pelo ADR: serve de sugestão, mas a
    auditoria não exige que o nome da fonte vire ele.
    """

    nome: str
    tipo: str
    descricao: str
    comprimento: int | None = None
    sinonimos: tuple[str, ...] = ()
    tipos_aceitos: tuple[str, ...] = ()
    proposto: bool = False
    chaves: frozenset[str] = field(
        init=False, repr=False, compare=False, default=frozenset()
    )

    def __post_init__(self) -> None:
        object.__setattr__(
            self, "chaves", frozenset(chave_de_casamento(s) for s in self.sinonimos)
        )
        if not self.tipos_aceitos:
            object.__setattr__(self, "tipos_aceitos", (self.tipo,))


def _glossario(*especs: EspecGlossario) -> dict[str, EspecGlossario]:
    return {e.nome: e for e in especs}


GLOSSARIO: dict[str, EspecGlossario] = _glossario(
    EspecGlossario(
        "ano",
        "int32",
        "Ano do fato ou da referência (quatro dígitos).",
        sinonimos=(
            "Ano",
            "nu_ano",
            "year",
            "co_ano",
            "ano_cmpt",
            "ano_referencia",
            "ano_ref",
            "anoref",
            "nr_ano",
        ),
    ),
    EspecGlossario(
        "mes",
        "int32",
        "Mês do calendário, de 1 a 12.",
        sinonimos=(
            "Mês",
            "MÊS",
            "month",
            "co_mes",
            "mes_cmpt",
            "nu_mes",
            "nr_mes",
            "mes_referencia",
        ),
    ),
    EspecGlossario(
        "competencia",
        "date",
        "Mês de competência, como o primeiro dia do mês.",
        sinonimos=(
            "dt_competencia",
            "competen",
            "Data_Referencia",
            "competenciamov",
            "mes_competencia",
        ),
    ),
    EspecGlossario(
        "sigla_uf",
        "string",
        "Sigla da unidade da federação (duas letras).",
        comprimento=2,
        sinonimos=(
            "uf",
            "UF",
            "sg_uf",
            "sg_uf_not",
            "Estado",
            "sigla_estado",
            "estado",
        ),
    ),
    EspecGlossario(
        "codigo_uf",
        "string",
        "Código IBGE da unidade da federação (dois dígitos).",
        comprimento=2,
        sinonimos=(
            "co_uf",
            "cod_uf",
            "cd_uf",
            "id_uf",
            "codigo_do_estado",
            "cod_estado",
        ),
    ),
    EspecGlossario(
        "codigo_municipio_ibge",
        "string",
        "Código IBGE do município (sete dígitos, com dígito verificador).",
        comprimento=7,
        sinonimos=(
            "id_municip",
            "co_municip",
            "codmunres",
            "cod_ibge",
            "Código do Município",
            "cod_municipio",
            "codigo_municipio",
            "co_municipio",
            "id_municipio",
            "cd_municipio",
            "cod_mun",
            "codmun",
            "codigo_ibge",
            "co_ibge",
            "cod_municipio_ibge",
        ),
    ),
    EspecGlossario(
        "nome_municipio",
        "string",
        "Nome do município.",
        sinonimos=(
            "municipio",
            "Município",
            "Municipio",
            "Nome do Município",
            "nm_municipio",
            "no_municipio",
            "nom_municipio",
            "municipio_nome",
        ),
    ),
    EspecGlossario(
        "cnpj",
        "string",
        "CNPJ completo, só dígitos (14), sem máscara; zeros à esquerda preservados.",
        comprimento=14,
        sinonimos=(
            "CNPJ",
            "cnpj_man",
            "ap_cnpjcpf",
            "CNPJ_FUNDO_CLASSE",
            "CNPJ_Fundo_Classe",
            "CNPJ_Companhia",
            "CNPJ_CIA",
            "CNPJ da Revenda",
            "nu_cnpj",
            "num_cnpj",
        ),
    ),
    EspecGlossario(
        "cnpj_cpf",
        "string",
        "Documento do agente: CNPJ de 14 posições ou CPF de 11, como a fonte "
        "publica, sem máscara.",
        sinonimos=("CNPJ/CPF", "cpf_cnpj"),
    ),
    EspecGlossario(
        "cnpj_basico",
        "string",
        "Raiz do CNPJ (oito dígitos).",
        comprimento=8,
        sinonimos=("cnpj_base", "cnpj_raiz", "cd_cnpj_basico"),
    ),
    EspecGlossario(
        "cpf",
        "string",
        "CPF, só dígitos, sem máscara; zeros à esquerda preservados.",
        sinonimos=("CPF", "nu_cpf", "num_cpf"),
    ),
    EspecGlossario(
        "cep",
        "string",
        "CEP, oito dígitos, sem hífen; zeros à esquerda preservados.",
        comprimento=8,
        sinonimos=("CEP", "Cep", "cod_cep", "nu_cep_ies", "cep_estab", "nu_cep"),
    ),
    EspecGlossario(
        "latitude",
        "float64",
        "Latitude em graus decimais (WGS84).",
        sinonimos=("Latitude", "LATITUDE", "val_latitude", "vl_latitude", "lat"),
    ),
    EspecGlossario(
        "longitude",
        "float64",
        "Longitude em graus decimais (WGS84).",
        sinonimos=(
            "Longitude",
            "LONGITUDE",
            "val_longitude",
            "vl_longitude",
            "lon",
            "lng",
        ),
    ),
    EspecGlossario(
        "valor",
        "decimal",
        "Valor da medida da linha, com unidade e escala declaradas no contrato.",
        tipos_aceitos=("decimal", "float64"),
        sinonimos=("value", "Valor de Venda"),
    ),
    # Propostos (fora da lista do ADR, levantados no lake): servem de sugestão.
    EspecGlossario(
        "sexo",
        "string",
        "Sexo ou gênero registrado (domínio da fonte).",
        sinonimos=(
            "cs_sexo",
            "ap_sexo",
            "tp_sexo",
            "ds_genero",
            "co_pac_sex",
            "genero",
            "Sexo",
        ),
        proposto=True,
    ),
    EspecGlossario(
        "codigo_pais",
        "string",
        "Código do país (domínio da fonte, preservado como texto).",
        sinonimos=("id_pais", "co_pais", "cod_pais", "pais", "PAIS", "País"),
        proposto=True,
    ),
    EspecGlossario(
        "nome_pais",
        "string",
        "Nome do país.",
        sinonimos=("pais", "PAIS", "País", "pais_exp", "nm_pais", "no_pais"),
        proposto=True,
    ),
    EspecGlossario(
        "nome_uf",
        "string",
        "Nome da unidade da federação.",
        sinonimos=("nom_estado", "nome_estado", "Estado", "no_uf", "nm_uf"),
        proposto=True,
    ),
)
"""Nomes conformados de conceitos transversais, por nome."""


def _indexar() -> dict[str, list[str]]:
    indice: dict[str, list[str]] = {}
    for nome, espec in GLOSSARIO.items():
        for chave in espec.chaves | {chave_de_casamento(nome)}:
            if nome not in indice.setdefault(chave, []):
                indice[chave].append(nome)
    return indice


_INDICE = _indexar()


@dataclass(frozen=True)
class SugestaoGlossario:
    """Um candidato do glossário para um nome da fonte; ``exata`` é casamento direto."""

    nome: str
    exata: bool


def sugerir_nome_glossario(nome_fonte: str) -> list[SugestaoGlossario]:
    """Candidatos do glossário para um cabeçalho da fonte (vazio: nenhum).

    Primeiro o casamento exato (sem caixa, acento nem pontuação) com um nome ou
    sinônimo do glossário; se houver, só ele é devolvido (um ou mais, quando o
    sinônimo serve a mais de um conceito: ``municipio``, ``Estado``, ``pais``).
    Sem casamento exato, tenta o aproximado: tira prefixos crípticos de fonte
    (``co_``, ``sg_``...) e sufixos de qualificação (``uf_emp`` -> ``uf``,
    ``pais_exp`` -> ``pais``), e devolve os candidatos com ``exata=False``.
    Os candidatos saem em ordem do glossário, os já adotados antes dos propostos.
    """
    exatos = _INDICE.get(chave_de_casamento(nome_fonte), [])
    if exatos:
        return _ordenar(exatos, True)
    aproximados: list[str] = []
    for variante in _variantes(nome_fonte):
        for nome in _INDICE.get(chave_de_casamento(variante), []):
            if nome not in aproximados:
                aproximados.append(nome)
        if aproximados:
            break
    return _ordenar(aproximados, False)


def _ordenar(nomes: list[str], exata: bool) -> list[SugestaoGlossario]:
    ordem = {n: i for i, n in enumerate(GLOSSARIO)}
    nomes = sorted(nomes, key=lambda n: (GLOSSARIO[n].proposto, ordem[n]))
    return [SugestaoGlossario(n, exata) for n in nomes]


def _variantes(nome_fonte: str) -> list[str]:
    """Formas mais curtas do nome da fonte, da mais para a menos fiel."""
    fichas = [f for f in normalizar_nome(nome_fonte).split("_") if f]
    prefixos = {p.rstrip("_") for p in PREFIXOS_CRIPTICOS}
    saida = []
    sem_prefixo = fichas[1:] if len(fichas) > 1 and fichas[0] in prefixos else fichas
    for lista in (sem_prefixo, fichas):
        for fim in range(len(lista), 0, -1):  # tira fichas do fim (uf_emp -> uf)
            variante = "_".join(lista[:fim])
            if variante and variante not in saida:
                saida.append(variante)
    # O nome inteiro já foi tentado como exato; as variantes são só as mais curtas.
    return [v for v in saida if chave_de_casamento(v) != chave_de_casamento(nome_fonte)]


def tipo_esperado_pelo_glossario(nome: str) -> str | None:
    """Tipo lógico que o glossário dá a ``nome`` (``None`` se não é do glossário).

    Só nomes conformados contam (``"sigla_uf"``), não sinônimos (``"uf"``). O tipo
    é o do contrato: ``string``, ``int32``, ``date``, ``float64`` ou ``decimal``.
    """
    espec = GLOSSARIO.get(nome)
    return espec.tipo if espec else None


# Prefixos de nome conformado e o tipo lógico que cada um exige.
_TIPOS_POR_PREFIXO: tuple[tuple[str, frozenset[str]], ...] = (
    ("data_hora_", frozenset({"timestamp"})),
    ("data_", frozenset({"date"})),
    ("hora_", frozenset({"time"})),
    ("codigo_", frozenset({"string"})),
    ("sigla_", frozenset({"string"})),
    ("nome_", frozenset({"string"})),
    ("descricao_", frozenset({"string"})),
)
# Nomes que começam por estas palavras medem ou contam: ``quantidade_cnpj`` é número.
_PREFIXOS_DE_MEDIDA = ("quantidade_", "total_", "numero_de_", "percentual_", "valor_")
# Palavras de um nome que denunciam identificador: nunca número.
IDENTIFICADORES = frozenset({"cnpj", "cpf", "cep", "cnae", "ncm", "cid", "cnes"})


def tipos_logicos_esperados(nome: str) -> frozenset[str] | None:
    """Tipos lógicos aceitos para a coluna ``nome`` (``None``: o nome não diz).

    Ordem: nome reservado (``geom_wkb`` binário, ``bbox_*`` ``float64``); nome do
    glossário (``cnpj`` texto, ``ano`` ``int32``, ``valor`` ``decimal`` ou
    ``float64``); prefixo semântico (``codigo_*``, ``sigla_*``, ``nome_*`` e
    ``descricao_*`` texto, ``data_*`` data, ``hora_*`` hora do dia, ``data_hora_*`` e
    ``data_hora`` instante);
    nome (que não começa por ``quantidade_``, ``total_``, ``numero_de_``,
    ``percentual_`` ou ``valor_``) com uma palavra de identificador (``cnpj``,
    ``cpf``, ``cep``, ``cnae``, ``ncm``, ``cid``, ``cnes``) ou terminado em
    ``_codigo``: texto. Os tipos lógicos são ``string``, ``int32``, ``int64``,
    ``float64``, ``decimal``, ``date``, ``time``, ``timestamp``, ``bool`` e ``binary``.
    """
    if nome in RESERVADOS:
        return frozenset({RESERVADOS[nome]})
    espec = GLOSSARIO.get(nome)
    if espec is not None and not espec.proposto:
        return frozenset(espec.tipos_aceitos)
    if nome == "data_hora":
        return frozenset({"timestamp"})
    for prefixo, tipos in _TIPOS_POR_PREFIXO:
        if nome.startswith(prefixo):
            return tipos
    if nome == "codigo" or nome.endswith("_codigo"):
        return frozenset({"string"})
    if not nome.startswith(_PREFIXOS_DE_MEDIDA) and IDENTIFICADORES & set(
        nome.split("_")
    ):
        return frozenset({"string"})
    if espec is not None:
        return frozenset(espec.tipos_aceitos)
    return None


def tipo_logico_de_arrow(tipo_arrow: str) -> str:
    """Tipo lógico de um tipo Arrow dado como texto (``str(field.type)``).

    ``string``/``large_string`` -> ``string``; ``int8``...``int32`` e ``uint8``,
    ``uint16`` -> ``int32``; ``int64``/``uint32``/``uint64`` -> ``int64``; ``float``,
    ``double`` e ``halffloat`` -> ``float64``; ``decimal128(p, s)`` -> ``decimal``;
    ``date32``/``date64`` -> ``date``; ``timestamp[...]`` -> ``timestamp``;
    ``time32[...]``/``time64[...]`` -> ``time``;
    ``bool`` -> ``bool``; ``binary``/``large_binary`` -> ``binary``. O resto
    (``null``, ``dictionary<...>``, listas) volta como veio, sem equivalente.
    """
    t = tipo_arrow.strip().lower()
    if t in ("string", "large_string", "utf8", "large_utf8"):
        return "string"
    if t in ("int8", "int16", "int32", "uint8", "uint16"):
        return "int32"
    if t in ("int64", "uint32", "uint64"):
        return "int64"
    if t in ("float", "double", "halffloat", "float16", "float32", "float64"):
        return "float64"
    if t.startswith("decimal"):
        return "decimal"
    if t.startswith("date"):
        return "date"
    if t.startswith("timestamp"):
        return "timestamp"
    if t.startswith("time"):  # time32[s], time64[us]: after "timestamp"
        return "time"
    if t in ("bool", "boolean"):
        return "bool"
    if t in ("binary", "large_binary"):
        return "binary"
    return t


# --- verificação ----------------------------------------------------------------------


@dataclass(frozen=True)
class ProblemaNome:
    """Um problema de um nome de coluna.

    ``gravidade`` é ``"erro"`` (o nome não conforma) ou ``"aviso"`` (conforma, mas
    é suspeito). ``codigo`` identifica a regra; ``mensagem`` é para o humano.
    """

    gravidade: str
    codigo: str
    mensagem: str

    @property
    def erro(self) -> bool:
        return self.gravidade == "erro"


def verificar_nome(nome: str) -> list[ProblemaNome]:
    """Problemas de um nome de coluna (``[]``: conforma).

    Erros: ``vazio``; ``acento`` (caractere não ASCII); ``maiuscula``;
    ``caractere_invalido`` (espaço, hífen, ponto, símbolo...); ``digito_inicial``
    (começa por dígito); ``tamanho`` (mais de 63 caracteres);
    ``reservado`` (nome do espaço dos reservados, ``_x``, ``bbox_x``, usado fora
    da lista); ``sinonimo_glossario`` (um sinônimo de um só nome do glossário em vez
    do nome conformado, como ``uf`` em vez de ``sigla_uf``; se o sinônimo serve a
    mais de um conceito, ou o nome é só proposto, é aviso ou nada).

    Aviso: ``prefixo_criptico`` (``co_``, ``nu_``, ``tp_``, ``sg_``, ``no_``,
    ``ds_``, ``nr_``, ``cd_``... em vez do nome por extenso).

    Os nomes reservados do motor (:data:`RESERVADOS`) conformam.
    """
    if nome in RESERVADOS:
        return []
    out: list[ProblemaNome] = []

    def erro(codigo: str, mensagem: str) -> None:
        out.append(ProblemaNome("erro", codigo, mensagem))

    if not nome:
        return [ProblemaNome("erro", "vazio", "nome vazio")]
    if not nome.isascii():
        erro(
            "acento",
            f"{nome!r}: caracteres fora de ASCII; sugestão {normalizar_nome(nome)!r}",
        )
    if nome != nome.lower():
        erro("maiuscula", f"{nome!r}: tem maiúsculas; o padrão é minúsculo")
    if nome.isascii() and re.search(r"[^0-9A-Za-z_]", nome):
        erro("caractere_invalido", f"{nome!r}: só letras, dígitos e _ são aceitos")
    if nome[0].isdigit():
        erro("digito_inicial", f"{nome!r}: deve começar por letra")
    if len(nome) > MAX_NOME:
        erro("tamanho", f"{nome!r}: {len(nome)} caracteres, o máximo é {MAX_NOME}")
    if nome.startswith("_") or nome.startswith("bbox_"):
        erro(
            "reservado",
            f"{nome!r}: nome do espaço reservado do motor, mas não é um deles",
        )
    if out:
        return out
    # Daqui em diante o nome já conforma ao padrão de forma; olha o glossário.
    if nome not in GLOSSARIO:
        candidatos = [s for s in sugerir_nome_glossario(nome) if s.exata]
        alvos = [s.nome for s in candidatos if not GLOSSARIO[s.nome].proposto]
        if alvos:
            texto = f"{nome!r} é nome de fonte; o nome conformado é " + " ou ".join(
                repr(a) for a in alvos
            )
            # Sinônimo que serve a mais de um conceito pode ser outra coisa.
            if len(candidatos) == 1:
                erro("sinonimo_glossario", texto)
            else:
                out.append(ProblemaNome("aviso", "sinonimo_glossario", texto))
    for prefixo, por_extenso in PREFIXOS_CRIPTICOS.items():
        if nome.startswith(prefixo) and len(nome) > len(prefixo):
            out.append(
                ProblemaNome(
                    "aviso",
                    "prefixo_criptico",
                    f"{nome!r}: prefixo {prefixo!r} é de fonte; "
                    f"prefira {por_extenso!r} por extenso",
                )
            )
            break
    return out


def nome_conforma(nome: str) -> bool:
    """Se ``nome`` não tem erro (avisos não contam)."""
    return not any(p.erro for p in verificar_nome(nome))
