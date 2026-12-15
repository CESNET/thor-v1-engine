# THOR V1: technická architektura systému

Pracovní návrh přílohy 1 k aktivitě A1.1 výroční zprávy THOR za rok 2026. Příloha rozvádí oddíl III.1 a popisuje spolupráci součástí V1 od přijetí domény po předání výsledku. Provozní sběr a tvorba datových sad jsou popsány samostatně ve výroční zprávě.

**Verze podkladů.** Pro návrh orchestrace je výchozím podkladem [specifikace orchestrátoru](../SPEC.md) v revizi `ccb8b1c`. Ta určuje syntaxi KFC, pravidla vykonávání toku a přesný formát interních zpráv a faktů. Trvalý odkaz na tuto revizi: <https://github.com/CESNET/thor-v1-engine/blob/ccb8b1c6b32e41e035d7e2269432fd4aceda0c64/SPEC.md>.

## 1. Úloha V1

V1 vyhodnocuje škodlivost doménových jmen. Podklady získává postupně: pokud stačí levnější pozorování, může rozhodnout bez dalších měření. Pokud nestačí, může si vyžádat například údaje DNS, vlastnosti certifikátu nebo analýzu obsahu webu. Druhy měření a podmínky pro jejich spuštění stanoví konfigurace toku.

Architektura odděluje tři rozhodnutí: **které domény se mají posoudit**, **jak se získají a vyhodnotí podklady** a **jak výsledek převezme odběratel**.

## 2. Logická architektura

```mermaid
flowchart TD
    subgraph prep["1. Příprava toku"]
        direction TB
        config["Konfigurace KFC a katalog služeb"] --> compiler["Validace a kompilace"]
        compiler --> artifact["Verzovaný graf"]
    end

    subgraph runtime["2. Zpracování domény ve V1"]
        direction TB
        input["Vstupní adaptér"] -->|"zařazení"| kafka["Kafka"]
        kafka ---|"výměna zpráv"| orchestrator["Orchestrátor"]
        kafka ---|"zadání a výsledky"| workers["Služby"]
        orchestrator ---|"čtení a zápis"| facts["Úložiště faktů"]
        orchestrator -->|"dokončení přes Kafka"| output["Výstupní adaptér"]
    end

    artifact ~~~ input
    artifact -->|"graf pro běh"| orchestrator
    output -.->|"plánované předání"| v2["Analytický systém V2"]
```

Plná šipka ukazuje směr předání. Čára bez šipky označuje výměnu zpráv nebo čtení a zápis. Přerušovaná šipka označuje navržené předání do V2. Verzovaný graf používá orchestrátor; domény přicházejí nezávisle přes vstupní adaptér. Kafka zprostředkovává interní zprávy V1 a úložiště kompatibilní se systémem Redis drží pracovní stav.

## 3. Odpovědnosti součástí

| Součást | Odpovědnost a hranice |
| --- | --- |
| **Vstupní adaptér** | Převádí údaje ze zdroje na požadavek na posouzení domény. Přenáší dostupný kontext, například původ nebo čas pozorování. |
| **Příprava toku** | Z konfigurace KFC a katalogu služeb vzniká verzovaný graf pro orchestrátor. Autor toku volí, ve kterých situacích už podklady stačí k rozhodnutí. Katalog vymezuje podklady, které jednotlivé služby potřebují a vracejí. |
| **Orchestrátor** | Spojuje požadavek s připraveným grafem, zadává práci službám a aktualizuje stav posouzení. Při rozhodování používá pravidla z grafu. |
| **Služby** | Přijímají zadání a vracejí výsledek podle kontraktu orchestrátoru. Tok může zapojit libovolnou službu, která dodržuje tento kontrakt a jejíž vstupy a výstupy popisuje katalog. Příkladem je kolektor, který získává pozorování, klasifikátor, který vypočítá hodnocení, nebo služba, která z pozorování odvozuje příznaky. |
| **Úložiště faktů** | Uchovává podklady a pracovní stav, které orchestrátor potřebuje během posouzení. |
| **Výstupní adaptér** | Převádí výsledek posouzení do podoby určené odběrateli. |

Při výměně služby je třeba zachovat formát i význam údajů. Rozhodovací pravidla rozlišují například nulové skóre, nedostupnou odpověď služby a neprovedené měření. Specifikace orchestrátoru popisuje [vyhodnocování chybějících faktů](../SPEC.md#missing-facts) a [rozhraní služeb](../SPEC.md#service-boundary).

## 4. Příprava a kontrola toku

Katalog je při psaní konfigurace přehledem dostupných služeb. U každé uvádí, které údaje služba potřebuje, co vrací a jaké argumenty přijímá. Autor se tak může při návrhu toku řídit rozhraním v katalogu, i když nezná implementaci jednotlivých služeb.

Kompilátor používá stejné deklarace ke kontrole celé konfigurace. Zachytí například odkaz na neznámou službu, překlep v názvu argumentu nebo hodnotu nesprávného typu. Kontroluje i návaznost úloh: pokud autor zavolá klasifikátor, který potřebuje údaje z certifikátu, a žádná předcházející úloha je neumí dodat, kompilátor konfiguraci odmítne. Autor může doplnit odpovídající službu nebo změnit její umístění v toku a výsledek si znovu ověřit bez spuštění sběru.

Stejnou kontrolu lze spustit samostatně při úpravě konfigurace nebo automaticky při kontrole změn v repozitáři. Po úspěšné kontrole vznikne verzovaný graf, ve kterém jsou závislosti mezi úlohami vyjádřeny přímo. Jestliže graf obsahuje úlohu pro získání certifikátu, může ji orchestrátor v příslušném okamžiku zadat. Zda konkrétní doména certifikát skutečně poskytne, se ukáže až při posouzení. Podrobnosti popisují [kontrola katalogu a toku](../SPEC.md#validation) a [kompilace](../SPEC.md#compilation).

## 5. Zpracování domény

### Zpracování více domén

Při zařazení domény orchestrátor přiřadí běhu [verzi toku](../SPEC.md#version-pinning), podle které jej zpracuje. Rozpracovaný běh si ji ponechá i po nasazení nové verze. [Korelační identifikátor](../SPEC.md#envelope) propojuje požadavek na zařazení domény, zadání službám, jejich výsledky a zprávu o dokončení téhož běhu.

Orchestrátor průběžně zpracovává zprávy ze systému Kafka. Když doména potřebuje výsledek náročnější služby, například analýzu obsahu webu, orchestrátor odešle zadání a uloží stav rozpracovaného posouzení. Mezitím může přijímat nové domény a zpracovávat výsledky pro jiné běhy. Jakmile odpověď dorazí, podle uloženého stavu naváže na zpracování příslušné domény. Jedna doména tak může dojít k verdiktu, zatímco jiná ještě čeká na podklady.

### Chybějící údaje a přeskočení kroků

Při přípravě toku lze ověřit, že katalog zná službu, která požadovaný údaj poskytuje. Dostupnost údaje pro konkrétní doménu se ukáže až při běhu. Dokud může odpověď dorazit, závislý krok čeká. Jestliže služba údaj nedodá a podle grafu už nemůže vzniknout, orchestrátor přeskočí kroky, které jej povinně potřebují.

Například služba nedokáže získat certifikát. Klasifikátor, který potřebuje údaje z certifikátu, se pak nespustí. Pokud na skóre tohoto klasifikátoru čeká další služba, přeskočí se také. Takto se přeskočení šíří po řetězci závislostí. Nezávislé kroky, například vyhodnocení dostupných údajů DNS, mohou pokračovat.

Rozhodovací brána posuzuje dostupné podklady podle své podmínky. Běžné porovnání s chybějícím údajem vyjde jako nesplněné. Brána přesto může rozhodnout podle jiné části podmínky, pokud jí dostupné údaje stačí. Pokud žádná brána nerozhodne a pro danou doménu už nic neběží ani se nemůže spustit, posouzení skončí bez verdiktu. Podrobnosti uvádí [pravidla šíření přeskočení a ukončení toku](../SPEC.md#lifecycle-skip-propagation-and-exhaustion).

### Příklad posouzení jedné domény

Vstupní adaptér předá doménu `ukazka.example` a dostupný čas jejího pozorování. Nejprve lze použít klasifikátor, který pracuje jen s názvem domény. Pokud jeho hodnocení splní podmínku pro ukončení, V1 vydá verdikt a další měření neobjedná. Jinak může podle zvoleného toku doplnit například pozorování DNS a využít je při druhém hodnocení.

Pokud dostupné podklady k rozhodnutí nestačí, V1 uzavře posouzení bez verdiktu. Pro odběratele zůstává škodlivost domény neurčená.

## 6. Hranice V1 a V2

Po dokončení posouzení má výstupní adaptér sestavit zprávu pro V2 z dohodnutých údajů. Předání je dokončeno až po potvrzení příjmu na straně V2.

Čas pozorování přebírá adaptér ze zdroje, pokud je k dispozici. Čas dokončení uvádí jako samostatný údaj o posouzení. Pro rozhraní zbývá dohodnout rozsah předávaných údajů, identitu předání, způsob potvrzení příjmu a pravidla pro opakované doručení. Formát interních zpráv popisuje [kontrakt zpráv v systému Kafka](../SPEC.md#kafka-message-contracts).

## 7. Změny rozhodování a adaptace modelů

Návrh odděluje změnu toku od změny klasifikačního modelu. Úprava podmínky pro časné ukončení mění, kdy se sbírají další podklady, i když klasifikátor používá stejný model. Přeučením na nově označených pozorováních se může změnit hodnocení, které služba vrací v témž stupni toku. Pokud se mění i význam vraceného skóre, je třeba ověřit, že dosavadní pravidla toku toto skóre stále interpretují správně.

**Doporučený práh služby.** Klasifikátor může v katalogu uvést doporučený práh pro své skóre. Autor toku pak může na tuto hodnotu odkázat jménem v podmínce brány, například pro časné ukončení posouzení. Kompilátor hodnotu uloží do konkrétní verze toku, takže změna doporučení ovlivní až nově sestavený tok. Způsob zápisu popisuje oddíl [Konstanty katalogu](../SPEC.md#catalogue-constants).

Nové příznaky pozorovaných domén, informace o hrozbách nebo zpětná vazba analytika mohou posloužit jako podklady pro změnu prahu nebo pro přeučení modelu. Volba podnětu ke změně, způsob ověření na nových datech a pravidla schválení modelu zůstávají otevřenými návrhovými rozhodnutími.
