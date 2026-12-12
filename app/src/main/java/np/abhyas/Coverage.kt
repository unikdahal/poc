package np.abhyas

internal fun MainActivity.paceCard() {
    val untried=study.untried()
    val newCount=untried.size
    val outstanding=untried.count{topicKeys.indexOf(it.topic)<minOf(15,day)*4}
    val days=if(day<=15)16-day else 24-day
    val pace=(newCount+days-1)/days
    body.box(fill=colors.surface,stroke=colors.line,pad=15,gap=12) {
        label("Syllabus coverage",18,bold=true)
        val total=study.families.size
        meter((total-newCount)*100/total)
        label("${total-newCount} of $total methods tried   ·   $outstanding left through day $day",14,colors.soft,gap=7)
        if(newCount>0){
            val until=if(day<=15)"before revision on day 16" else "by the end of the plan"
            label("Aim for $pace new methods per day to finish $until. Reviews count toward your daily goal separately.",14,colors.soft,gap=7)
            button("Continue coverage   →",false){open{coverage()}}
        } else button("Review weak topics",false){mainTab(2)}
    }
}

internal fun MainActivity.coverage() {
    heading("First pass","Syllabus coverage")
    caption("Try one question from each method. Sets rotate through the four sections for each day, beginning with the earliest gaps. Confident recall is tracked in Progress.")
    val pending=study.untried()
    val backlog=pending.filter{topicKeys.indexOf(it.topic)<(day-1)*4}
    if(backlog.isNotEmpty()){
        body.tile("Catch up   ·   ${backlog.size} remaining","Try up to 10 from earlier days"){start("Catch up",backlog.take(10))}
    }
    if(pending.isNotEmpty())body.button("Next ${minOf(10,pending.size)} new methods"){start("First pass",pending.take(10))}
    for(d in 1..15) {
        val sections=topicsFor(d)
        val todo=pending.filter{it.topic in sections}
        val total=planCards(d).distinctBy{it.family}.size
        body.tile("Day $d    ·    ${planName(d)}","${total-todo.size} / $total tried    ·    ${if(todo.isEmpty())"Review" else "Start up to 10"}") {
            if(todo.isEmpty())practice("Review day $d",planCards(d),10)
            else start("Day $d · First pass",todo.take(10))
        }
    }
}
