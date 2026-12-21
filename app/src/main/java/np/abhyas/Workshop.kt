package np.abhyas

internal fun MainActivity.mockWorkshop(s:Session) {
    val topics=study.reviewTopics(s).take(6)
    if(topics.isEmpty())return
    link("Review priority sections","Worked examples from ${topics.joinToString(", ")}",1,3){
        workshop(topics)
    }
}

// The prediction and solution are ungraded. Only the separate question records an attempt.
internal fun MainActivity.workshop(topics:List<String>,light:Boolean=false) {
    var index=0
    var revealed=false
    fun move(delta:Int) {
        index+=delta
        revealed=false
        render()
    }
    open {
        val key=topics[index]
        val topic=study.bank.topics.getValue(key)
        val example=topic.workshop
        heading("Example ${index+1} of ${topics.size}   ·   $key",example.name)
        caption(topic.title)
        body.box(fill=colors.surface,pad=16,gap=14) {
            label("Predict the answer",14,colors.teal,true)
            label(example.prompt,18,bold=true,gap=8)
        }
        if(!revealed) {
            caption("Try it from memory. Checking the solution leaves your score unchanged.")
            body.button("Show reasoning"){revealed=true;redraw()}
        } else {
            body.box(fill=colors.mint,pad=16,gap=12) {
                label("Work it through",15,colors.green,true)
                label(example.solution,16,gap=7)
            }
            body.box(fill=colors.honey,pad=16,gap=10) {
                label("Watch for this",15,colors.amber,true)
                label(example.trap,16,gap=7)
            }
            if(!light)body.button("Try the challenge",false){
                start("Challenge · $key",listOf(study.challenge(key)))
            }
        }
        foot.pad(14,10)
        foot.box(true) {
            if(index>0){button("Previous",false,1f,0){move(-1)};space()}
            if(index<topics.lastIndex)button("Next example",true,1f,0){move(1)}
            else button("Done",true,1f,0){back()}
        }
    }
}
