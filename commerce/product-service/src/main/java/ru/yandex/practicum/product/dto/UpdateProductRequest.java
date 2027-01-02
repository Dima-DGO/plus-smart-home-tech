package ru.yandex.practicum.product.dto;

import jakarta.validation.constraints.DecimalMin;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Size;
import java.math.BigDecimal;

public record UpdateProductRequest(

        @Size(max = 255, message = "Название не может быть длиннее 255 символов")
        @Pattern(regexp = "(?s).*\\S.*", message = "Название товара не может быть пустым")
        String name,

        @Size(max = 2000, message = "Описание не может быть длиннее 2000 символов")
        @Pattern(regexp = "(?s).*\\S.*", message = "Описание не может быть пустым")
        String description,

        @DecimalMin(value = "0.01", message = "Цена должна быть больше нуля")
        BigDecimal price,

        Long categoryId,

        String imageUrl,

        Boolean active
) {
}
