"""Tests for Agent 4 order splitter."""
from __future__ import annotations

import pytest

from agents.agent4_execution.executor.split_orders import calcular_chunks, validar_chunks


# ---------------------------------------------------------------------------
# Basic splitting
# ---------------------------------------------------------------------------

def test_250_divide_en_3_chunks():
    chunks = calcular_chunks(250.0, max_chunk=100.0, min_chunk=5.0)
    assert len(chunks) == 3
    assert max(chunks) <= 100.0
    assert abs(sum(chunks) - 250.0) < 0.01


def test_suma_chunks_igual_total():
    for size in [50.0, 100.0, 103.0, 150.0, 250.0, 375.0, 500.0]:
        chunks = calcular_chunks(size, max_chunk=100.0, min_chunk=5.0)
        assert abs(sum(chunks) - size) < 0.02, f"size={size}, sum={sum(chunks)}"


def test_size_menor_100_no_divide():
    chunks = calcular_chunks(75.0, max_chunk=100.0, min_chunk=5.0)
    assert len(chunks) == 1
    assert chunks[0] == pytest.approx(75.0)


def test_size_exactamente_100_no_divide():
    chunks = calcular_chunks(100.0, max_chunk=100.0, min_chunk=5.0)
    assert chunks == [100.0]


def test_chunk_minimo_5_usd_se_redistribuye():
    """$103 → last chunk would be $3 < $5 → redistribute to 2 even chunks."""
    chunks = calcular_chunks(103.0, max_chunk=100.0, min_chunk=5.0)
    assert all(c >= 5.0 for c in chunks), f"chunk below min: {chunks}"
    assert abs(sum(chunks) - 103.0) < 0.02


def test_redistribucion_chunks_todos_iguales():
    """When redistributing, all chunks should be roughly equal."""
    chunks = calcular_chunks(103.0, max_chunk=100.0, min_chunk=5.0)
    assert len(chunks) == 2
    # Both chunks should be approximately 51.5
    assert all(abs(c - 51.5) < 1.0 for c in chunks)


def test_200_divide_exactamente_en_2():
    chunks = calcular_chunks(200.0, max_chunk=100.0, min_chunk=5.0)
    assert len(chunks) == 2
    assert all(c == 100.0 for c in chunks)


def test_size_menor_min_chunk_levanta_error():
    with pytest.raises(ValueError, match="min_chunk"):
        calcular_chunks(3.0, max_chunk=100.0, min_chunk=5.0)


def test_chunks_grandes():
    chunks = calcular_chunks(500.0, max_chunk=100.0, min_chunk=5.0)
    assert len(chunks) == 5
    assert all(c == 100.0 for c in chunks)


# ---------------------------------------------------------------------------
# validar_chunks
# ---------------------------------------------------------------------------

def test_validar_chunks_correcto():
    chunks = [100.0, 100.0, 50.0]
    assert validar_chunks(chunks, 250.0) is True


def test_validar_chunks_chunk_bajo_minimo():
    chunks = [100.0, 2.0]  # 2 < 5 min
    assert validar_chunks(chunks, 102.0) is False


def test_validar_chunks_suma_incorrecta():
    chunks = [100.0, 100.0]
    assert validar_chunks(chunks, 250.0) is False  # sum=200 ≠ 250


def test_validar_chunks_lista_vacia():
    assert validar_chunks([], 100.0) is False
