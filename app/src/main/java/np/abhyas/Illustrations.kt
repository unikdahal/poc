package np.abhyas

import android.content.Context
import android.graphics.*
import android.view.View
import android.view.MotionEvent
import androidx.core.graphics.PathParser
import kotlin.math.min

// 24-unit line icons. Text labels are always present for actions and navigation.
internal val glyphs=listOf(
    "M3,11 L12,3 L21,11 V20 Q21,21 20,21 H15 V14 H9 V21 H4 Q3,21 3,20 Z",
    "M12,6 Q8,3 2,5 V19 Q8,17 12,20 Q16,17 22,19 V5 Q16,3 12,6 V20",
    "M4,11 C4,1 20,1 20,11 C20,20 10,23 5,17 M4,6 V11 H9 M12,8 V12 L15,14",
    "M9,4 H5 V21 H19 V4 H15 M9,3 H15 V7 H9 Z M8,12 H16 M8,16 H13",
    "M4,20 V14 H7 V20 Z M11,20 V9 H14 V20 Z M18,20 V4 H21 V20 Z",
    "M4,7 H9 M13,7 H20 M9,5 H13 V9 H9 Z M4,17 H13 M17,17 H20 M13,15 H17 V19 H13 Z",
    "M3,15 L8,10 L12,14 L21,5 M15,5 H21 V11",
    "M5,3 H19 V21 L12,16 L5,21 Z",
    "M3,21 L5,15 L17,3 Q18,2 19,3 L21,5 Q22,6 21,7 L9,19 Z M14,6 L18,10 M5,15 L9,19",
    "M5,4 V21 M5,5 Q9,1 14,5 Q17,7 21,4 V14 Q17,17 13,14 Q9,11 5,15",
    "M9,5 L16,12 L9,19",
    "M15,5 L8,12 L15,19",
    "M14,2 L4,14 H11 L10,22 L20,9 H13 Z",
    "M3,14 L2,7 L15,3 L16,5 M6,8 H22 V20 H6 Z M10,12 H18 M10,16 H15",
    "M3,5 Q3,3 5,3 H19 Q21,3 21,5 V19 Q21,21 19,21 H5 Q3,21 3,19 Z M3,9 H21 M8,1 V5 M16,1 V5 M7,14 H10 M14,14 H17 M7,17 H10",
    "M17,17 L22,22 M18,10 A8,8 0,1 1,2,10 A8,8 0,1 1,18,10 Z",
    "M4,13 L9,18 L20,6",
    "M6,6 L18,18 M6,18 L18,6",
    "M9,18 H15 M10,21 H14 M9,15 C9,12 5,12 5,8 A7,7 0,1 1,19,8 C19,12 15,12 15,15 Z",
    "M12,2 A10,10 0,1 0,12,22 A10,10 0,1 0,12,2 M12,6 V12 L16,14",
    "M4,12 H20 M14,6 L20,12 L14,18",
    "M7,3 L20,12 L7,21 Z",
    "M5,9 L12,16 L19,9",
    "M9,14 L15,10 M4,19 L9,14 M15,10 L20,5 M3,16 H7 V20 H3 Z M7,12 H11 V16 H7 Z M13,8 H17 V12 H13 Z M18,3 H22 V7 H18 Z",
    "M5,5 H19 V19 H5 Z M9,9 H15 V15 H9 Z M9,2 V5 M15,2 V5 M9,19 V22 M15,19 V22 M2,9 H5 M2,15 H5 M19,9 H22 M19,15 H22",
    "M7,6 L1,12 L7,18 M17,6 L23,12 L17,18 M14,3 L10,21",
    "M12,2 L22,7 L12,12 L2,7 Z M2,12 L12,17 L22,12 M2,17 L12,22 L22,17",
    "M9,2 H15 V8 H9 Z M12,8 V12 M5,16 V12 H19 V16 M2,16 H8 V22 H2 Z M16,16 H22 V22 H16 Z",
    "M12,2 L21,7 V17 L12,22 L3,17 V7 Z M12,22 V12 L21,7 M3,7 L12,12",
    "M3,6 C3,1 21,1 21,6 C21,11 3,11 3,6 V18 C3,23 21,23 21,18 V6 M3,12 C3,17 21,17 21,12",
    "M4,5 H20 V19 H4 Z M4,10 H20 M10,10 V19",
    "M10,3 Q11,11 19,12 Q11,13 10,21 Q9,13 1,12 Q9,11 10,3 Z M19,2 V8 M16,5 H22",
    "M3,7 H21 V20 H3 Z M9,7 V4 H15 V7 M3,11 Q12,16 21,11 M12,12 V15",
    "M12,3 A9,9 0,1 1,12,21 A9,9 0,1 1,12,3 M12,7 A5,5 0,1 1,12,17 A5,5 0,1 1,12,7 M12,12 L20,4 M18,6 V2 M18,6 H22",
    "M8,21 C-1,15 8,9 8,6 L10,11 Q14,7 12,2 C21,7 24,17 16,21 Q18,16 13,13 Q7,17 8,21 Z",
    "M12,4 V20 M4,12 H20",
    "M4,4 H10 V10 H4 Z M14,4 H20 V10 H14 Z M4,14 H10 V20 H4 Z M14,14 H20 V20 H14 Z"
)

class Glyph(context:Context,index:Int,color:Int):View(context) {
    private val path=PathParser.createPathFromPathData(glyphs[index])
    init {importantForAccessibility=IMPORTANT_FOR_ACCESSIBILITY_NO}
    private val pen=Paint(Paint.ANTI_ALIAS_FLAG).apply {
        this.color=color;style=Paint.Style.STROKE;strokeCap=Paint.Cap.ROUND
        strokeJoin=Paint.Join.ROUND;strokeWidth=1.9f
    }
    override fun onDraw(c:Canvas) {
        c.translate((width-height)/2f,0f);c.scale(height/24f,height/24f);c.drawPath(path,pen)
    }
}

class Dial(context:Context,private val value:Int,private val total:Int,private val colors:Palette):View(context) {
    private val pen=Paint(Paint.ANTI_ALIAS_FLAG).apply {style=Paint.Style.STROKE;strokeCap=Paint.Cap.ROUND}
    override fun onDraw(c:Canvas) {
        val d=width*.1f
        pen.strokeWidth=d;pen.color=colors.line;pen.style=Paint.Style.STROKE
        c.drawCircle(width*.5f,height*.5f,width*.5f-d,pen)
        pen.color=colors.teal
        c.drawArc(d,d,width-d,height-d,-90f,360f*value.coerceIn(0,total)/total,false,pen)
        pen.style=Paint.Style.FILL;pen.textAlign=Paint.Align.CENTER
        pen.textSize=width*.225f;pen.isFakeBoldText=true
        val label=if(value>0 && value*100<total)"<1%" else "${value*100/total}%"
        c.drawText(label,width*.5f,height*.58f,pen)
    }
}

class Scratch(context:Context,private val colors:Palette):View(context) {
    private val strokes=mutableListOf<Path>()
    private val pen=Paint(Paint.ANTI_ALIAS_FLAG).apply {
        strokeWidth=resources.displayMetrics.density*2.6f;strokeCap=Paint.Cap.ROUND;strokeJoin=Paint.Join.ROUND
    }
    init {setBackgroundColor(colors.paper);contentDescription="Handwritten working area"}
    fun undo(){if(strokes.isNotEmpty())strokes.removeAt(strokes.lastIndex);invalidate()}
    fun clear(){strokes.clear();invalidate()}
    override fun onTouchEvent(e:MotionEvent):Boolean {
        when(e.actionMasked) {
            MotionEvent.ACTION_DOWN -> {parent?.requestDisallowInterceptTouchEvent(true);strokes.add(Path().apply{moveTo(e.x,e.y);lineTo(e.x+.1f,e.y)})}
            MotionEvent.ACTION_MOVE -> strokes.lastOrNull()?.lineTo(e.x,e.y)
            MotionEvent.ACTION_UP -> {parent?.requestDisallowInterceptTouchEvent(false);performClick()}
        }
        invalidate()
        return true
    }
    override fun performClick():Boolean {super.performClick();return true}
    override fun onDraw(c:Canvas) {
        pen.style=Paint.Style.FILL;pen.color=colors.line
        val step=(20*resources.displayMetrics.density).toInt()
        for(x in step until width step step)for(y in step until height step step)c.drawCircle(x.toFloat(),y.toFloat(),pen.strokeWidth*.36f,pen)
        pen.style=Paint.Style.STROKE;pen.color=colors.ink
        strokes.forEach {c.drawPath(it,pen)}
    }
}
