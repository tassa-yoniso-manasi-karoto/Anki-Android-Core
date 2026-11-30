<script lang="ts">
    import * as tr from "@generated/ftl";
    import type { DeckOptionsState } from "./lib";
    import SpinBoxRow from "./SpinBoxRow.svelte";

    export let state: DeckOptionsState;
    const auxData = state.currentAuxData;

    const KUMA3_KEY = "kuma3.deckoptions";
    function kuma3Options(aux: Record<string, unknown>): Record<string, unknown> {
        const value = aux[KUMA3_KEY];
        return typeof value === "object" && value !== null && !Array.isArray(value)
            ? (value as Record<string, unknown>)
            : {};
    }
    const storedReviewsPerNewCard = (aux: Record<string, unknown>) =>
        Number(kuma3Options(aux).reviews_per_new_card) || 0;
    let reviewsPerNewCard = 0;
    $: reviewsPerNewCard = storedReviewsPerNewCard($auxData);
    $: if (storedReviewsPerNewCard($auxData) !== reviewsPerNewCard) {
        auxData.set({
            ...$auxData,
            [KUMA3_KEY]: {
                ...kuma3Options($auxData),
                reviews_per_new_card: reviewsPerNewCard,
            },
        });
    }
</script>

<SpinBoxRow bind:value={reviewsPerNewCard} defaultValue={0}>
    <slot>
        <span title={tr.deckConfigReviewsPerNewCardTooltip()}>
            {tr.deckConfigReviewsPerNewCard()}
        </span>
    </slot>
</SpinBoxRow>
