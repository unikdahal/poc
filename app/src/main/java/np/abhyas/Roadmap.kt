package np.abhyas

import com.google.gson.Gson
import com.google.gson.JsonObject
import java.time.LocalDate

val firstDay: LocalDate = LocalDate.of(2026, 12, 21)

internal sealed class PlanDay(val title:String, val action:String) {
    class Chapter(val number:Int,val focus:String) : PlanDay(chapters[number-1],"Start 18 questions") {
        val topics=topicKeys.filter { it.startsWith("$number.") }
    }
    class Paper(name:String,val split:List<Int>) : PlanDay(name,"Start full mock")
    object Repair : PlanDay("Repair missed concepts","Practise 12 questions")
    object Applied : PlanDay("Calculations, code & diagrams","Practise 12 questions")
    object Recall : PlanDay("Light recall & formulas","Open field notes")
}

internal val lessonDays=listOf(
    PlanDay.Chapter(1,"Calculate a voltage drop, check AC units and explain how an op-amp changes gain."),
    PlanDay.Chapter(2,"Simplify a Boolean expression and trace a counter. Explain how an interrupt changes execution."),
    PlanDay.Chapter(3,"Trace pointer updates on paper and predict which C++ method runs."),
    PlanDay.Chapter(4,"Follow an instruction through the CPU and compare cache access with main memory."),
    PlanDay.Chapter(5,"Work out a subnet range and trace a request from DNS lookup to transport."),
    PlanDay.Chapter(6,"Trace an input through an automaton and apply two graphics transformations in order."),
    PlanDay.Chapter(7,"Trace a sort, check a database dependency and compare page replacement decisions."),
    PlanDay.Chapter(8,"Turn a requirement into a test case and match UML relationships to code."),
    PlanDay.Chapter(9,"Compare search strategies, update a probability and calculate a neuron’s output."),
    PlanDay.Chapter(10,"Find a critical path and compare project costs. Review NEC registration and professional duties.")
)
internal val roadmap=lessonDays+listOf(
    PlanDay.Paper("Model layout",modelSplit),
    PlanDay.Repair,
    PlanDay.Paper("Balanced mock",evenSplit),
    PlanDay.Applied,
    PlanDay.Recall
)

internal fun Progress.dayOn(date:LocalDate) =
    (date.toEpochDay()-startDate+1).coerceIn(1L,roadmap.size.toLong()).toInt()

internal const val TARGET=70
private const val STRETCH=75
internal fun targetLabel(mark:Int)=if(mark==TARGET)"$TARGET–$STRETCH" else mark.toString()

internal fun Progress.scoreFeedback(score:Int):String = when {
    score<target -> {
        val gap=target-score
        "$gap ${if(gap==1)"mark" else "marks"} to reach $target."
    }
    target!=TARGET -> "Target of $target reached."
    score>=STRETCH -> "Stretch goal of $STRETCH reached."
    else -> "Target of $target reached. Aim for $STRETCH next."
}

// Leave a gap between a recall cue and its application in the same section.
internal fun Study.coreSet(chapter:PlanDay.Chapter,now:Long):List<Card> {
    val sets=chapter.topics.map{guided(it,now)}
    return (0..2).flatMap{round->sets.map{it[round]}}
}

internal fun Study.followUp(chapter:PlanDay.Chapter,now:Long) = chapter.topics.flatMap { key ->
    val items=topic(key)
    val applied=items.filter { it.worked }
    session(items.filter{it.kind=="Case"},1,now) +
        session(applied.ifEmpty{items.filter{it.kind=="Concept"}},1,now)
}

internal fun Study.repairSet(now:Long):List<Card> {
    // Include blanks and lucky guesses even when they have no outstanding review.
    val retry=p.mocks.firstOrNull{it.full}?.retry.orEmpty().map{byId.getValue(it)}
    val weakTopics=weak().take(3).flatMap{topic(it)}
    return (retry.shuffled()+recovery(12,now)+session(weakTopics,12,now)+mixed(12,now))
        .distinctBy{it.scenario}.take(12)
}

internal fun Study.appliedSet(now:Long) = listOf("Numerical","Code","Diagram").flatMap { kind ->
    session(cards.filter{it.kind==kind},4,now)
}

// Old installs and backups stored defaults alongside personal settings.
// Upgrade only those defaults, once, so later changes survive a restart.
internal fun readProgress(root:JsonObject):Progress {
    val progress=Gson().fromJson(root,Progress::class.java)
    if(!root.has("planVersion")) {
        if(progress.startDate==LocalDate.of(2026,12,12).toEpochDay()) progress.startDate=firstDay.toEpochDay()
        if(progress.target==85) progress.target=TARGET
    }
    return progress
}

// The last day revisits attempted challenges only, with unresolved ones first.
internal fun Study.finalRecall()=lessonDays.mapNotNull { day ->
    day.topics.map{challenge(it)}.filter{it.id in p.records}
        .sortedWith(compareByDescending<Card>{p.records.getValue(it.id).missed}
            .thenBy{p.records.getValue(it.id).due}).firstOrNull()?.topic
}
