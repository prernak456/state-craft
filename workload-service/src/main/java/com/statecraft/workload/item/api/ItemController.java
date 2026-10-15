package com.statecraft.workload.item.api;

import com.statecraft.workload.item.domain.Item;
import com.statecraft.workload.item.repository.ItemRepository;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.PositiveOrZero;
import java.util.List;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

@RestController
public class ItemController {

    private final ItemRepository itemRepository;

    @Value("${statecraft.workload.version}")
    private String workloadVersion;

    public ItemController(ItemRepository itemRepository) {
        this.itemRepository = itemRepository;
    }

    @GetMapping("/version")
    public VersionResponse version() {
        return new VersionResponse(workloadVersion);
    }

    @GetMapping("/items")
    public List<ItemResponse> listItems() {
        return itemRepository.findAll().stream().map(ItemResponse::from).toList();
    }

    @GetMapping("/items/{id}")
    public ItemResponse getItem(@PathVariable long id) {
        return itemRepository.findById(id)
                .map(ItemResponse::from)
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "item " + id + " not found"));
    }

    @PostMapping("/items")
    @ResponseStatus(HttpStatus.CREATED)
    public ItemResponse createItem(@Valid @RequestBody CreateItemRequest request) {
        Item saved = itemRepository.save(new Item(request.displayName(), request.priceCents()));
        return ItemResponse.from(saved);
    }

    public record VersionResponse(String workloadVersion) {
    }

    public record CreateItemRequest(@NotBlank String displayName, @PositiveOrZero long priceCents) {
    }

    public record ItemResponse(Long id, String displayName, long priceCents) {
        static ItemResponse from(Item item) {
            return new ItemResponse(item.getId(), item.getDisplayName(), item.getPriceCents());
        }
    }
}
