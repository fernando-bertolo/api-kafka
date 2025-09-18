package org.bertolo.apikafka.dto;

public record OrdemCompra(
        Long id,
        String produto,
        int quantidade,
        Double preco
) {
}
