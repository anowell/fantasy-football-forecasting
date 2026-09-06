<script lang="ts">
  import { onMount } from 'svelte';
  import { goto } from '$app/navigation';
  onMount(() => goto('/draft', { replaceState: true }));
</script>

<a href="/draft">Open draft room →</a>
