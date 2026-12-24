"""Série anual no contrato de colunas: definição, casamento e expansão.

Uma entrada ``[[coluna]]`` com ``anos = [primeiro, ultimo]`` é um *modelo*: ``nome``,
cada ``nome_na_fonte`` e, se houver, ``descricao`` levam o marcador ``{ano}``. Contra o
cabeçalho de uma fonte o modelo vira uma coluna concreta por ano presente, igual à que
seria declarada à mão (:func:`resolver`). O módulo não depende de
:mod:`quantilica.analytics.schema` (que o usa); trabalha sobre os ``Field`` por
atributo.
"""

from __future__ import annotations

import re
from collections import Counter
from collections.abc import Iterable, Iterator, Sequence
from dataclasses import dataclass, replace
from typing import TYPE_CHECKING, Any

from quantilica.analytics.lake_nomes import chave_de_casamento

if TYPE_CHECKING:
    from quantilica.analytics.schema import DataContract, Field

MARCADOR = "{ano}"
ANO_MIN = 1000
ANO_MAX = 9999
_QUATRO_DIGITOS = re.compile(r"[0-9]{4}")


def anos_validos(anos: Any) -> bool:
    """Dois inteiros (não booleanos) com ``1000 <= primeiro <= ultimo <= 9999``."""
    return (
        isinstance(anos, (tuple, list))
        and len(anos) == 2
        and all(type(a) is int for a in anos)
        and ANO_MIN <= anos[0] <= anos[1] <= ANO_MAX
    )


def _com_ano(texto: str, ano: int) -> str:
    return texto.replace(MARCADOR, str(ano))


def _concreta(f: Field, ano: int) -> Field:
    """A coluna que o modelo ``f`` declara para ``ano`` (sem ``anos``, não obrigatória).

    ``obrigatoria`` do modelo vale para a série (ao menos um ano), não para cada ano.
    """
    return replace(
        f,
        name=_com_ano(f.name, ano),
        nome_na_fonte=tuple(_com_ano(n, ano) for n in f.nome_na_fonte),
        description=None if f.description is None else _com_ano(f.description, ano),
        required=False,
        anos=None,
    )


def amostras(fields: Iterable[Field]) -> Iterator[Field]:
    """Os campos, com cada modelo trocado por sua coluna do primeiro ano.

    Serve às regras que olham uma coluna só (padrão do nome, nome reservado, nomes
    repetidos). Um modelo com ``anos`` inválido usa o ano 1000.
    """
    for f in fields:
        if f.anos is None:
            yield f
        else:
            yield _concreta(f, f.anos[0] if anos_validos(f.anos) else ANO_MIN)


@dataclass(frozen=True)
class _Padrao:
    """Texto com um ano de quatro dígitos entre ``prefixo`` e ``sufixo``."""

    prefixo: str
    sufixo: str
    primeiro: int
    ultimo: int

    def ano_de(self, texto: str) -> int | None:
        """O ano do texto (qualquer um de quatro dígitos) ou ``None`` se não casa."""
        fim = len(texto) - len(self.sufixo)
        if (
            fim < len(self.prefixo) + 4
            or not texto.startswith(self.prefixo)
            or not texto.endswith(self.sufixo)
            or not _QUATRO_DIGITOS.fullmatch(texto, len(self.prefixo), fim)
        ):
            return None
        return int(texto[len(self.prefixo) : fim])

    def casa_na_faixa(self, texto: str) -> bool:
        ano = self.ano_de(texto)
        return ano is not None and self.primeiro <= ano <= self.ultimo

    def sobrepoe(self, outro: _Padrao) -> bool:
        """Algum texto casa com os dois padrões (qualquer que seja a faixa de anos).

        Compara posição a posição, sem enumerar anos: o custo depende do tamanho
        dos modelos, não da faixa. Dois modelos iguais se sobrepõem.
        """
        if len(self.prefixo) + len(self.sufixo) != len(outro.prefixo) + len(
            outro.sufixo
        ):
            return False
        return all(
            _compativel(a, b)
            for a, b in zip(self._moldes(), outro._moldes(), strict=True)
        )

    def _moldes(self) -> list[str | None]:
        """Um item por posição do texto: o caractere fixo, ou ``None`` num dígito."""
        return [*self.prefixo, *([None] * 4), *self.sufixo]


def _compativel(a: str | None, b: str | None) -> bool:
    """Duas posições de moldes podem ter o mesmo caractere."""
    if a is None or b is None:
        fixo = a or b
        return fixo is None or fixo in "0123456789"
    return a == b


def _padrao(modelo: str, f: Field, dobrar: bool) -> _Padrao:
    prefixo, _, sufixo = modelo.partition(MARCADOR)
    if dobrar:
        prefixo, sufixo = chave_de_casamento(prefixo), chave_de_casamento(sufixo)
    return _Padrao(prefixo, sufixo, f.anos[0], f.anos[1])  # type: ignore[index]


def _padroes(f: Field, dobrar: bool) -> list[_Padrao]:
    """Um padrão por nome que a fonte pode usar para a série (o próprio incluso)."""
    return [_padrao(m, f, dobrar) for m in f.source_names]


def _marcadores(f: Field, where: str) -> list[str]:
    out: list[str] = []
    if f.name.count(MARCADOR) != 1:
        out.append(f"{where}: {MARCADOR} deve aparecer exatamente uma vez em nome")
    out.extend(
        f"{where}: {MARCADOR} deve aparecer exatamente uma vez no nome na fonte {n!r}"
        for n in f.nome_na_fonte
        if n.count(MARCADOR) != 1
    )
    return out


def _problemas_da_serie(f: Field, where: str) -> list[str]:
    out = _marcadores(f, where)
    if not anos_validos(f.anos):
        out.append(
            f"{where}: anos deve ser [primeiro, ultimo], dois inteiros com "
            f"{ANO_MIN} <= primeiro <= ultimo <= {ANO_MAX} (veio {f.anos!r})"
        )
    return out


def _conflitos(valid: list[Field], fields: Sequence[Field]) -> list[str]:
    """Nomes (no lake e na fonte) que uma série produz e outra coluna também.

    Uma coluna comum conflita quando o nome dela cai na faixa da série. Duas séries
    conflitam quando seus modelos se sobrepõem, qualquer que seja a faixa de cada
    uma (o esquema de um arquivo não pode depender de onde a faixa foi cortada).
    """
    out: list[str] = []
    for i, s in enumerate(valid):
        where = f"coluna {s.name!r}"
        nome = _padrao(s.name, s, dobrar=False)
        fonte = _padroes(s, dobrar=True)
        for g in fields:
            if g is s or g.anos is not None:
                continue
            if nome.casa_na_faixa(g.name):
                out.append(
                    f"{where}: a coluna {g.name!r} tem nome que a série também produz"
                )
            for texto in g.source_names:
                chave = chave_de_casamento(texto)
                if any(p.casa_na_faixa(chave) for p in fonte):
                    out.append(
                        f"{where}: o nome na fonte {texto!r} da coluna {g.name!r} "
                        "também seria produzido pela série"
                    )
        for t in valid[i + 1 :]:
            if nome.sobrepoe(_padrao(t.name, t, dobrar=False)):
                out.append(f"{where}: a série {t.name!r} produz o mesmo nome no lake")
            if any(p.sobrepoe(q) for p in fonte for q in _padroes(t, dobrar=True)):
                out.append(f"{where}: a série {t.name!r} produz o mesmo nome na fonte")
    return out


def problemas(fields: Sequence[Field]) -> list[str]:
    """Regras da série que a leitura do contrato confere (uma mensagem por problema).

    ``anos`` são dois inteiros de quatro dígitos em ordem; ``{ano}`` aparece
    exatamente uma vez em ``nome`` e em cada ``nome_na_fonte`` do modelo e em nenhum
    texto de coluna sem ``anos``; nenhuma outra coluna nem série produz um nome (no
    lake ou na fonte) que o modelo também produz. O padrão do nome com um ano
    substituído é conferido pelas regras comuns, sobre :func:`amostras`.
    """
    out: list[str] = []
    valid: list[Field] = []
    for f in fields:
        where = f"coluna {f.name!r}"
        if f.anos is None:
            out.extend(
                f"{where}: {MARCADOR} só vale numa coluna com anos (em {texto!r})"
                for texto in f.source_names
                if MARCADOR in texto
            )
            continue
        found = _problemas_da_serie(f, where)
        out.extend(found)
        if not found:
            valid.append(f)
    return out + _conflitos(valid, fields)


def exigir_concreta(
    contract: DataContract, operacao: str, error: type[Exception]
) -> None:
    """Recusa uma operação de colunas concretas sobre um contrato com série."""
    series = [f.name for f in contract.fields if f.anos is not None]
    if series:
        raise error(
            f"o contrato {contract.dataset_id!r} tem coluna(s) em série {series}: "
            f"{operacao} precisa de colunas concretas; resolva o contrato contra os "
            "nomes da fonte com DataContract.resolve(nomes) antes"
        )


def _serie_do_cabecalho(
    contract: DataContract,
    header: str,
    series: dict[int, list[_Padrao]],
    error: type[Exception],
) -> tuple[int, int] | None:
    """``(posição da série, ano)`` a que o cabeçalho pertence, ou ``None``.

    Um ano fora de ``anos`` é erro (nenhuma série o aceita); um cabeçalho que duas
    séries aceitam também.
    """
    key = chave_de_casamento(header)
    hits = {
        i: ano
        for i, pads in series.items()
        for p in pads
        if (ano := p.ano_de(key)) is not None
    }
    inside = {
        i: ano
        for i, ano in hits.items()
        if contract.fields[i].anos[0] <= ano <= contract.fields[i].anos[1]  # type: ignore[index]
    }
    if len(inside) > 1:
        raise error(
            f"a coluna {header!r} da fonte casa com mais de uma série do contrato "
            f"{contract.dataset_id!r}: {[contract.fields[i].name for i in inside]}"
        )
    if inside:
        return next(iter(inside.items()))
    for i, ano in hits.items():
        f = contract.fields[i]
        raise error(
            f"a coluna {header!r} da fonte tem o ano {ano}, fora da faixa "
            f"{f.anos[0]} a {f.anos[1]} da série {f.name!r} do contrato "  # type: ignore[index]
            f"{contract.dataset_id!r} (amplie anos no contrato)"
        )
    return None


def _anos_da_fonte(
    contract: DataContract, source_names: Iterable[str], error: type[Exception]
) -> dict[int, dict[int, str]]:
    """``{posição da série: {ano: cabeçalho}}`` do que a fonte traz.

    Um cabeçalho que uma coluna comum declara é dela. Os demais que casam com uma
    série e cujo ano cai fora de ``anos`` são um erro, qualquer que seja a política
    de colunas extras.
    """
    comuns = {
        chave_de_casamento(t)
        for f in contract.fields
        if f.anos is None
        for t in f.source_names
    }
    series = {
        i: _padroes(f, dobrar=True) for i, f in enumerate(contract.fields) if f.anos
    }
    achados: dict[int, dict[int, str]] = {i: {} for i in series}
    for header in source_names:
        if chave_de_casamento(header) in comuns:
            continue
        if (achado := _serie_do_cabecalho(contract, header, series, error)) is not None:
            i, ano = achado
            achados[i].setdefault(ano, header)
    return achados


def resolver(
    contract: DataContract, source_names: Iterable[str], error: type[Exception]
) -> list[Field]:
    """Os campos do contrato com cada série trocada por suas colunas concretas.

    Para cada série entram os anos de ``anos[0]`` até o maior que a fonte traz, em
    ordem crescente, na posição do modelo (os que a fonte não traz ficam ausentes,
    como se declarados à mão). Uma série ``obrigatoria`` exige ao menos um ano.

    Raises:
        error: A fonte tem coluna de série fora de ``anos``, ou casando com duas
            séries, ou falta a série obrigatória, ou duas entradas dariam o mesmo nome.
    """
    achados = _anos_da_fonte(contract, source_names, error)
    out: list[Field] = []
    for i, f in enumerate(contract.fields):
        if f.anos is None:
            out.append(f)
        elif achados[i]:
            out.extend(_concreta(f, a) for a in range(f.anos[0], max(achados[i]) + 1))
        elif f.required:
            raise error(
                f"o contrato {contract.dataset_id!r} exige as colunas {[f.name]}, "
                "ausentes na fonte"
            )
    contagem = Counter(f.name for f in out)
    if repetido := next((n for n, c in contagem.items() if c > 1), None):
        raise error(
            f"o contrato {contract.dataset_id!r}: a coluna {repetido!r} sai de mais "
            "de uma entrada"
        )
    return out
