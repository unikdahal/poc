package np.abhyas

internal fun MainActivity.paceCard() {
    val attempted=p.records.keys.mapNotNull{study.byId[it]?.topic}.toSet()
    val scheduled=lessonDays.take(day).flatMap{it.topics}
    val gaps=scheduled.filterNot{it in attempted}
    body.box(fill=colors.surface,stroke=colors.line,pad=15,gap=12) {
        label("Syllabus coverage",18,bold=true)
        meter(attempted.size*100/topicKeys.size)
        label("${attempted.size} of ${topicKeys.size} sections started",14,colors.soft,gap=7)
        if(gaps.isNotEmpty()){
            label("${gaps.size} left through day ${minOf(day,lessonDays.size)}. Start with section ${gaps.first()}.",14,colors.soft,gap=7)
            button("Continue coverage   →",false){open{coverage()}}
        } else {
            label("All scheduled sections started. Review uncertain answers before adding more questions.",14,colors.soft,gap=7)
            button("Review weak topics",false){mainTab(2)}
        }
    }
}

internal fun MainActivity.coverage() {
    heading("First pass","Syllabus coverage")
    caption("Start all six sections in each chapter. Extra sets rotate through untried methods, beginning with earlier chapters.")
    val pending=study.untried()
    val gaps=lessonDays.take(day).flatMap{it.topics}.filter{study.seen(study.topic(it))==0}
    if(gaps.isNotEmpty()){
        body.tile("Unstarted sections   ·   ${gaps.size}","Try one question from each of the next ${minOf(10,gaps.size)} sections"){
            start("Catch up",gaps.take(10).map{study.guided(it,now).first()})
        }
    }
    if(pending.isNotEmpty())body.button("Next ${minOf(10,pending.size)} new methods"){start("First pass",pending.take(10))}
    for(task in lessonDays) {
        val pool=task.topics.flatMap{study.topic(it)}
        val todo=pending.filter{it.topic in task.topics}
        val total=pool.distinctBy{it.family}.size
        body.tile("Day ${task.number}    ·    ${task.title}","${total-todo.size} / $total tried    ·    ${if(todo.isEmpty())"Review" else "Start up to 10"}") {
            if(todo.isEmpty())practice("Review day ${task.number}",pool,10)
            else start("Day ${task.number} · First pass",todo.take(10))
        }
    }
}
